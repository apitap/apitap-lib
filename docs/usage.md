# apitap — usage guide

apitap copies whole tables between databases, fast. One function, no config files, no
pipeline DAGs. This guide covers everything the library does today. For benchmark
methodology see [benchmarks/README.md](../benchmarks/README.md); for the architecture
see the [README](../README.md#architecture-adding-a-database).

## Install

```bash
pip install apitap
```

Wheels ship for **Linux x86-64** (PGO-built and gated), **Linux aarch64**, and **macOS arm64** (Python ≥ 3.9, one `abi3` wheel per platform, plus an sdist). No Rust toolchain needed.

## Quickstart

```python
import apitap

report = apitap.transfer(
    "postgres://user:pass@src-host:5432/db",
    "postgres://user:pass@dst-host:5432/db",
    table="public.events",
)
print(f"{report.rows:,} rows in {report.elapsed_ms} ms over {report.parallel} pipes")
```

One call = one full-table copy: the source table is read in parallel key ranges,
streamed into a staging table on the destination, and atomically swapped in. The
route is picked from the URL schemes:

```python
# Postgres → Postgres: raw binary COPY passthrough (no row decode at all)
apitap.transfer("postgres://…/srcdb", "postgres://…/dstdb", table="public.events")

# Postgres → ClickHouse: binary COPY transcoded in-flight to RowBinary
apitap.transfer("postgres://…/srcdb", "clickhouse://default:pass@ch-host:8123/db",
                table="public.events")

# MySQL → ClickHouse: binary wire protocol decoded straight into RowBinary
apitap.transfer("mysql://root:pass@my-host:3306/srcdb", "clickhouse://…/db",
                table="events")

# MySQL → Postgres: wire decode → binary COPY (lossless, exact decimals)
apitap.transfer("mysql://…/srcdb", "postgres://…/dstdb", table="events")
```

## Connection URLs

| database | scheme | notes |
|---|---|---|
| Postgres | `postgres://` or `postgresql://` | standard DSN: `postgres://user:pass@host:5432/db` |
| MySQL / MariaDB | `mysql://` | `mysql://user:pass@host:3306/db` — **apitap requires TLS off-loopback since 0.55.1**; on a trusted network add `?ssl-mode=disabled` (measured: −20% wall on a 10M-row transfer — the whole stream otherwise pays AES-GCM). MariaDB 10.x is a first-class source, CDC included (see [Batch CDC](#batch-cdc-modelog_based)). |
| ClickHouse | `clickhouse://` | HTTP interface: `clickhouse://user:pass@host:8123/db`. Port defaults to 8123; `clickhouse+https://` (or port 8443) switches to TLS. Also works as a **source** into ClickHouse — see [ClickHouse source](#clickhouse-source-ch--ch). |
| Google Sheets (source) | `gsheets://` | `gsheets://<spreadsheet_id>?credentials=/path/key.json` — the id from the sheet's URL. See [Google Sheets source](#google-sheets-source). |
| GitHub (source) | `github://` | `github://<owner>/<repo>[/dir]?ref=main` — CSV files as tables. See [GitHub source](#github-source-csv-files-as-tables). |
| GitHub API (source) | `github+api://` | `github+api://<owner>/<repo>` — issues, PRs, commits, stars … as typed tables. See [GitHub API source](#github-api-source-the-project-as-tables). |
| Google Cloud Storage (destination) | `gcs://` | `gcs://<bucket>[/prefix]?format=csv\|parquet&credentials=/path/key.json`. See [GCS destination](#gcs-destination-csv--parquet-files). |
| S3-compatible (destination) | `s3://` | `s3://<bucket>[/prefix]?format=parquet[&endpoint=…]` — AWS, MinIO, R2, OVH/Scaleway/Hetzner. See [S3-compatible destination](#s3-compatible-destination-parquet-files). |
| Apache Iceberg (destination) | `iceberg://` | `iceberg://<catalog-host:port>/<namespace>?warehouse=…[&endpoint=…]` — any REST catalog (Lakekeeper, Polaris, Nessie, Glue, R2, S3 Tables) on S3-compatible storage. Full replace, append AND merge. See [Apache Iceberg destination](#apache-iceberg-destination). |

Table names may be schema-qualified (`public.events`, `mydb.events`); unqualified
Postgres names resolve through the connection's `search_path`. Materialized views
work as Postgres sources.

**Percent-encode credentials.** A URL is not a config file. A password containing
`/`, `@`, `:`, `?` or `#` ends the userinfo early and the URL quietly means
something else: a leading `/` in a password reads as the start of the path, and
the parser then reports a nonsense port. Build the URL with the encoder your
language already ships:

```python
from urllib.parse import quote
pw = quote(os.environ["DB_PASS"], safe="")     # safe="" — the default leaves '/' raw
url = f"clickhouse+https://user:{pw}@ch.example:443/analytics"
```

apitap decodes the userinfo back before authenticating, so the server sees the
real password on every route.

When a URL does not parse, the error names the character that broke it and
shows the authority the parser actually saw — with the password replaced by its
length, never its text:

```
mysql url: invalid port number
  read as: mysql://root:<8 chars, hidden>@db.internal:3307
  the password contains '@' — those are URL syntax, not text, so they end the
  authority early and the parser reports the damage further along
  percent-encode the password before it goes in the URL:
      from urllib.parse import quote
      url = f"scheme://{user}:{quote(password, safe='')}@{host}:{port}/{db}"
```

## API

### `apitap.transfer(src, dst, table, *, dest_table=None, parallel=None, cursor=None, chunk_bytes=None, durable=True, mode="replace", engine=None, order_by=None, on_cluster=None, partition_by=None, changelog=False, slots=None) -> TransferReport`

| parameter | default | meaning |
|---|---|---|
| `src`, `dst` | — | connection URLs (see above); the pair picks the route |
| `table` | — | source table, optionally schema-qualified |
| `dest_table` | same as `table` | destination table name |
| `parallel` | auto | concurrent range pipes. Auto derives from the container's CPU count **and** cgroup memory limit (details below). An explicit value is never overridden. `0` is rejected. |
| `cursor` | auto | numeric column used to split the table into ranges. Auto-detects a single-column integer primary key. |
| `chunk_bytes` | auto | bytes coalesced per network send (floor 64 KiB). Auto = 4 MiB, but on a memory-capped box the engine may thin to 2 MiB when that buys extra pipes (measured 1.3-1.8× faster). An explicit value is never thinned. |
| `durable` | `True` | Postgres destinations only — see [Durability](#durability) |
| `mode` | `"replace"` | `"append"` / `"merge"` — see [Incremental sync](#incremental-sync-append--merge) |
| `engine` | `MergeTree` | ClickHouse destinations only — see [ClickHouse table engines](#clickhouse-table-engines) |
| `order_by` | cursor | ClickHouse destinations only — `ORDER BY` of the created table |
| `on_cluster` | — | ClickHouse destinations only — run the table DDL `ON CLUSTER` |
| `partition_by` | auto | ClickHouse/BigQuery changelog tables — the column to partition on, or a `{table: column}` map. See [`changelog=True`](#changelogtrue--the-destination-as-an-audit-trail-not-a-replica) |
| `changelog` | `False` | `mode="log_based"` only — keep every operation instead of collapsing to the final image. See [`changelog=True`](#changelogtrue--the-destination-as-an-audit-trail-not-a-replica) |
| `slots` | `1` | `mode="log_based"` multi-table groups only — split the group across N replication slots drained in parallel. See [Parallel slots](#parallel-slots-slotsn) |

### `apitap.request_stop()`

Asks a running transfer to stop at its next safe point: the current CDC window
finishes draining what it has, applies it, advances the watermark, and the
`transfer()` call returns normally with a report of the rows it landed.
Harmless when no transfer is running — every run clears the flag as it starts.
See [Stopping a run on purpose](#stopping-a-run-on-purpose).

### `TransferReport`

| field | meaning |
|---|---|
| `rows` | rows landed in the destination |
| `elapsed_ms` | wall-clock duration, including connection time |
| `parallel` | pipes actually used (`0` = empty source, `1` = single stream) |

Errors raise `ValueError` for invalid input (unknown table, bad URL, unsupported
type, `parallel=0`) and `RuntimeError` for transfer failures. A failed transfer
never touches the existing destination table.

One transfer failure has its own type: **`apitap.LockedError`** (a `RuntimeError`
subclass, so `except RuntimeError` still catches it) means another run already
holds this destination table. It is raised at `prepare`, before a row moves, so
a scheduler can back off without wondering what got written:

```python
try:
    apitap.transfer(src, dst, table="public.orders")
except apitap.LockedError:
    return          # another run has it; come back on the next tick
```

Branch on the type, not on the message text — see
[Two runs, one table](failure-modes.md#two-runs-one-table).

## How a transfer runs

1. **Probe** — the source catalog is read once: columns, native types, nullability,
   primary key.
2. **Wire-format negotiation** — the fastest format both sides speak is picked
   automatically. Postgres→ClickHouse uses binary→`RowBinary` transcoding when every
   column has a binary mapping, and falls back to text↔`TabSeparated` (with
   server-side casts) when one doesn't — the copy still runs, just through the text
   lane.
3. **Staging** — rows land in `<dest_table>__apitap_staging`, never in the live table.
4. **Parallel spans** — the table is split into many contiguous key ranges feeding a
   work-stealing queue; each pipe holds one connection on each side.
5. **Atomic swap** — Postgres: `DROP` + `RENAME` in one transaction; ClickHouse:
   `EXCHANGE TABLES`. Readers never observe a partial table.

### Parallelism and memory

Auto `parallel` is route-specific (measured, not guessed): Postgres→Postgres uses up
to 8 pipes (destination COPY is writer-bound), ClickHouse destinations up to 32,
MySQL→Postgres up to 16. The auto value is then capped by the cgroup memory
limit. <!-- claim: memory.parquet-fits-cage --> Each pipe is priced at
10 × `chunk_bytes` (fitted to measured whole-container peaks,
benchmarks/profiling.md) plus what the destination's loader declares it holds per
pipe. For Postgres, ClickHouse and MySQL that is nothing more. For the parquet
lanes (S3, GCS, BigQuery, Iceberg) it is two more chunk-sized copies, an 11 MiB
fixed term — the 8 MiB part buffer, a 1 MiB frame buffer and a 2 MiB page — and
three row groups; an Iceberg merge adds one more part buffer and page for the
delete-file companion. A 40 MiB reserve comes on top. In a small container the
parquet row group shrinks (24 → 8 → 4 MiB) before a pipe is given up, and the
engine thins the chunk to 2 MiB only when that buys a pipe under the full price.
Memory is `parallel ×` (chunk-scale buffers + destination residency): never the
table size, never the size of a merge delta. Bytes stream with TCP backpressure.
One of those lanes is covered by construction only:
(the GCS lane has no gate leg: the gate's service account is BigQuery-only)

What that model buys, for the parquet lanes on a 4-core box (which asks for 8
pipes). Every cell is priced by `pipes ×` (chunk buffers + residency) `+` the
40 MiB reserve:

| container | 0.57.0 plans | modeled peak |
|---|---|---|
| 128 MiB | 1 pipe — 4 MiB chunk, 8 MiB row group | 123 MiB |
| 256 MiB | 4 pipes — 2 MiB chunk, 4 MiB row group | 228 MiB |
| 1 GiB | 8 pipes — 4 MiB chunk, 8 MiB row group | 704 MiB |

0.56.0 charged a pipe `10 × chunk_bytes` and nothing else, so at 256 MiB it
planned 8 pipes of 2 MiB and called it 200 MiB — while a parquet pipe at the fat
chunk really held 85–88 MiB (benchmarks/profiling.md). That gap is what the
residency term closes. A cage too small for even one pipe's full price runs the
one-pipe floor above the model, exactly as in 0.56.0. Iceberg `mode="merge"` pays
for its delete-file companion inside the row group rather than with a pipe: 3
pipes at 256 MiB, 2 MiB chunk, 8 MiB row group. An explicit `parallel` is never
overridden — the row group drops to a rung that fits, or to the 4 MiB floor, and
a note says which.

### Cursor and PK-less tables

A **full** Postgres transfer or read splits by physical TID ranges (PostgreSQL
14+) — full parallelism with no index at all, whatever integer column the table
has. The integer-cursor split is used where TID ranges do not exist or do not
carry the delimiter: a `delta` predicate (append/merge), a server older than
PG 14, and a partitioned parent.

Range splitting needs a numeric column; by default apitap uses the table's
single-column integer primary key. **MySQL sources** fall back to a single
stream.

Pass `cursor="some_int_column"` to choose that column for the delta split and
for the full-run fallback above (works for non-PK columns; rows where the cursor
is NULL are not covered by range predicates — prefer NOT NULL columns). On
PG 14+ a full run ignores `cursor=` and uses TID ranges.

## The route matrix

Every source reaches every destination, enforced by a completeness test
(`cargo test` fails on any pair that is neither wired nor consciously
deferred with a reason), so a new source can't ship half-wired.

### ClickHouse source (ch → ch)

```python
apitap.transfer("clickhouse://user:pass@src-host:8123/db",
                "clickhouse://user:pass@dst-host:8123/db",
                table="events")
```

ClickHouse-to-ClickHouse relays `RowBinary` untouched. The source asks for
the format the destination already eats, so no encoder runs in between:
**10M rows server-to-server in 8.4 s, or 20.6 s at peak 125 MB inside a
0.5 CPU / 256 MB container**, checksum-exact. Two details matter:

- Every column is `CAST` to the type the destination will declare, because
  the widths do not round-trip (`Date` is 2 bytes on the wire but lands as
  `Date32` at 4; `DateTime` is 4 and lands as `DateTime64(6)` at 8). Types
  outside the delivery vocabulary — `Array`, `Map`, `Tuple`, `Enum`,
  `IPv4/6`, `Int128+` — arrive as `String`, so every table transfers.
- Plain `MergeTree` tables split across parallel spans on their integer
  sorting key. `ReplacingMergeTree` and the rest of the collapsing family
  read as **one span**: a merge between two requests rewrites rows, so N
  separate snapshots would not agree.

Other destinations from a ClickHouse source (`postgres`, `mysql`,
`iceberg`, …) are deferred with a reason — each needs its own wire encoder.

Type notes for Postgres → MySQL — the lane covers integers, floats, `bool`,
`date`, `timestamp`/`timestamptz`, `NUMERIC` within MySQL's `DECIMAL` bounds
(precision ≤ 65, scale 0–30, scale ≤ precision), `varchar`/`char`/`text`,
`json`/`jsonb`, `uuid` and `bytea`; anything else (`time`, `interval`,
arrays, `inet`, enums, ranges, …) is refused at negotiation and the error
names the offending columns — cast them in a source view. Values MySQL
cannot hold fail loudly in-flight instead of being zero-coerced by
`LOAD DATA`: NaN/±Infinity, dates outside MySQL's year 1000–9999 range, and
unconstrained-`NUMERIC` values beyond `DOUBLE` range (in-range unconstrained
`NUMERIC` lands in a `DOUBLE` column — 17 significant digits, documented
lossy; declare a precision for exact `DECIMAL`). Bounded `varchar(n)`
becomes `VARCHAR(n)` (so string PKs work up to 768 chars); an unbounded-text
PK is refused with a cast hint. One normalization caveat: MySQL's `JSON`
type rewrites documents on load (duplicate keys collapse, key order and
whitespace are not preserved, numbers beyond 64-bit/double precision are
rounded) — cast `json` to `text` in a source view if byte fidelity matters.

Format notes:
`gcs://…&format=csv` needs the Postgres
text lane — every other source uses `format=parquet` there; BigQuery takes
the other sources via its Parquet lane, which means a MySQL column with no
Parquet mapping (`bit`, `binary`/`blob`, `DECIMAL` beyond 38 digits) can't
reach BigQuery/GCS until cast in a source view — the error says so.

## Multi-table transfers

One call moves a list of tables, or a whole schema, through one resource
budget:

```python
apitap.transfer(src, dst, tables=["public.orders", "public.users"])
apitap.transfer(src, dst, schema="public")      # every base table in the schema
apitap.transfer(src, dst, schema="mydb")        # MySQL: the database
```

Exactly one of `table`, `tables`, `schema` picks the scope; destination tables
keep their source names (`dest_table` is single-table only).

**The budget.** A multi-table run gets exactly the pipe budget a single-table run
would (route CPU heuristic, capped by the cgroup memory model, or your explicit
`parallel`). Tables draw pipes from that one pool. They start largest first,
each atomically acquires its ask (sized from the planner's row estimates), and
the grant is re-fitted the moment the real span count is known: a table
that can't split (say, no integer PK on a MySQL source) hands its pipes straight
back to the siblings; one whose stats under-estimated tops back up from whatever
is free. Peak memory stays at the single-table ceiling, `budget × ~8×chunk +
reserve`, whether you move 1 table or 500. Small tables take one pipe each and
overlap the big ones, so N small tables cost far less than N separate calls
(shared connection pools, shared auth, one catalog probe).

**Per-table isolation.** Every table keeps the single-table guarantees — own
staging, atomic swap, 0-row guard. If some tables fail, the rest keep going;
at the end a `MultiTransferError` is raised whose `.report.tables` lists every
outcome, and the tables that succeeded ARE committed. The report's `parallel`
is the shared budget; each `TableResult.parallel` is the pipe count that table
actually ran with.

**Schema scope details.**

- Postgres: base tables, partitioned parents and materialized views travel;
  partition/`INHERITS` children whose parent sits in the same schema are skipped
  (the parent's scan covers their rows — listing both would double them). A
  child whose parent lives in *another* schema is copied standalone.
- MySQL: base tables of the named database (views are derived data and stay).
- apitap's own artifacts (`*__apitap_staging`, `*__apitap_old`, `_apitap_state`)
  never travel.
- Colliding destination names fail **up front**, before any table moves —
  including `a.events` + `b.events` into ClickHouse/MySQL/BigQuery (both would
  land on bare `events`) and `events` + `public.events` on Postgres (one
  relation under two spellings).

**Mixing full and incremental tables.** `mode=` applies to the whole call, so
group your tables by how they should land. One call per group, each group
moving through its own budget:

```python
# dimensions / small tables → full refresh
apitap.transfer(src, dst,
    tables=["public.dim_products", "public.dim_regions"], mode="replace")

# append-only facts (events, logs) → incremental append,
# per-table watermark auto-detected from the integer PK
apitap.transfer(src, dst,
    tables=["public.events", "public.api_logs"], mode="append")

# update-prone tables → merge (upsert by PK), updated_at cursor so
# UPDATEs travel; start these with mode="merge" from their FIRST run
apitap.transfer(src, dst,
    tables=["public.orders", "public.customers"],
    mode="merge", cursor="updated_at")
```

Rule of thumb: `replace` for dimensions and PK-less tables, `append` for
append-only facts, `merge` + an `updated_at` cursor for anything that gets
UPDATEd. Group merge tables that share the cursor column (one `cursor=` serves
the whole call).

**Incremental across many tables.** `mode="append"`/`"merge"` apply per table —
each table keeps its own watermark, so a delta run moves exactly each table's
delta (verified: +50k on one table and +1k on another moved 51,000 rows, not a
reload). An explicit `cursor=` applies to *every* table in the run, so leave it
auto unless all tables share the column (e.g. `cursor="updated_at"` across a
uniformly-designed schema). Two semantics worth repeating from the incremental
section:

- **Merge needs the destination PRIMARY KEY.** Start the tables you intend to
  merge with `mode="merge"` from their FIRST run — the merge bootstrap creates
  the PK on the destination. A destination first created by `replace`/`append`
  has no PK and a later merge refuses it loudly.
- **A PK cursor doesn't see UPDATEs** to rows below the watermark. For
  update-prone tables use an `updated_at`-style cursor — verified in the
  multi-table path: 100 updates + 10 inserts moved exactly 110 rows, upserted
  with zero duplicates.

## Incremental sync (append & merge)

```python
# only rows past the destination's current max(cursor) — stateless watermark
apitap.transfer(src, dst, table="public.events", mode="append")

# upsert changed + new rows by the destination's PRIMARY KEY
apitap.transfer(src, dst, table="public.events", mode="merge", cursor="updated_at")
```

- **The watermark lives in `_apitap_state`**, a small table in the destination
  database: one row per (destination table, source), holding the exact
  `max(cursor)` value of the last successful load, the mode, row count, and sync
  time. On Postgres it is written **in the same transaction** as the data, so state
  and data can never drift apart; because it lives in the destination DB it is also
  backed up and restored *together with* the data (restore from a backup and the
  watermark rewinds with it). The source key is credential-free
  (`postgres://host:5432/db::table`). Per-source rows make fan-in safe: two sources
  appending into one table keep independent watermarks. If the state row is missing
  (tables built by older versions, or by plain replace), the run falls back once to
  deriving the watermark from the data and writes the row.
- Because the watermark comes from the state row — not from `max()` over the data —
  **other processes may write to the destination table without corrupting the
  sync**.
- **Resets behave sanely**: `mode="replace"` clears every state row for the
  destination (all sources — the swap destroyed their rows too), and a `TRUNCATE`d
  destination is treated as watermark-less (full resync on the next incremental
  run). Adding a *second* source to a destination that already has state rows
  requires an explicit choice — the run fails loudly instead of guessing a
  watermark; seed a state row manually or rebuild with replace.
- **Since 0.55.0**, two runs of one destination table are **refused**, at
  `prepare`, before a row moves: the second exits non-zero with a `locked:`
  error naming the other run, and nothing is written. Fan-in still works — two
  `append` runs from DIFFERENT sources into one table are allowed, because
  their watermarks are independent. A bulk run killed with SIGKILL leaves its
  staging object behind, and later runs of that table refuse until you drop it;
  the error names it. A `log_based` drain killed the same way leaves a lock that
  clears itself once its lease lapses (`APITAP_LEASE_TTL_SECS`, 300 s), and the
  next run resumes from the watermark — except during a first run's full load,
  which also leaves the load's own lock and staging for you to drop, since a bulk
  run's artifacts are never collected. Two runs that start in the very same
  instant can both be refused; nothing is written when they are. See [Two runs,
  one table](failure-modes.md#two-runs-one-table) for the matrix and for why
  nothing collects a bulk leftover automatically.
- Do not schedule two syncs of the same (source, destination) pair to overlap.
  On 0.55.0+ the second is refused rather than landing the same delta twice; on
  earlier versions it is not, so a scheduler's own concurrency setting (Airflow
  `max_active_runs=1`, a cron `flock`) is worth having either way. (The
  ClickHouse state table is a `ReplacingMergeTree`; it self-compacts old state
  versions in the background.)
- **`append`** loads rows with `cursor >` watermark and lands them atomically
  (Postgres: one transaction; ClickHouse: a metadata-only partition attach — the
  append-mode sibling of `EXCHANGE TABLES`). Cost is proportional to the delta, not
  the table: 1M new rows appended onto a 10M-row table in ~10 s.
- **`merge`** (Postgres destinations) loads rows with `cursor >=` watermark and
  upserts them by the destination's PRIMARY KEY (`INSERT … ON CONFLICT DO UPDATE`,
  deduplicated per key on the highest cursor value). Use a `last_updated`-style
  cursor so updated rows re-enter the delta.
- **Bootstrap**: if the destination table doesn't exist, the run is a full replace —
  and a merge bootstrap also recreates the source's PRIMARY KEY on the destination
  so the next run can upsert.
- **Cursors** may be integer or date/time columns. Integer cursors parallelize the
  delta over ranges; timestamp cursors parallelize via Postgres TID ranges (other
  sources read the delta in one stream — deltas are small).
- **Schema drift** (source columns ≠ destination columns) fails with a clear error;
  run once with `mode="replace"` to realign.

### Incremental semantics you must know

- **Append assumes the cursor is monotonic with COMMIT order.** Cursor values are
  assigned before commit — a transaction that commits late with a lower id/timestamp
  than an already-loaded row is *permanently skipped* by `cursor > watermark`. This
  is inherent to stateless cursor incremental (every such tool shares it). For
  update-prone or concurrently-written tables, prefer `merge` with a fine-grained
  `updated_at` cursor, or schedule runs with a safety lag behind the writers.
- **Same-cursor ties**: `append`'s strict `>` skips rows that share the exact
  watermark value but arrive later — don't use coarse cursors (`date`, second-
  precision timestamps under heavy write rates) with append; `merge`'s `>=` re-reads
  the boundary and dedupes instead.
- **Rows with a NULL cursor are never synced** by incremental modes.
- **Dropping the destination table does not reset its state.** The table's
  `_apitap_state` row (its watermark, or a `log_based` log position) stays on the
  destination, and the next run goes by it: it does not start over on its own, and
  the run is refused with a message saying what to clear. To start over, delete
  the row with the bare table name the error names
  (`DELETE FROM _apitap_state WHERE dest_table = 'orders'`; on ClickHouse
  `ALTER TABLE _apitap_state DELETE WHERE dest_table = 'orders'`), and for
  `log_based` on Postgres drop the slot the error names if you want it gone. Then run again:
  the next run is a full load.
- **ClickHouse**: incremental requires ClickHouse ≥ 23.6 (the session timezone is
  pinned to UTC so naive-datetime watermarks are frame-exact on any server timezone).
  `merge` on ClickHouse is not supported yet. The state row can't be written
  atomically with the partition attach, so the effective watermark is the GREATEST
  of the state row and the data — a crash between the two merely re-reads a bounded
  delta, never skips ahead.
- Parallel delta spans don't share a snapshot: a row updated *while the run reads*
  can appear in two spans. `merge` dedupes this; under `append`, treat the source
  table as insert-only (that's what append is for).
- On replace, index/constraint/grant restore runs *after* the atomic swap — a crash
  in that narrow window loses the captured DDL (the data is intact). Column DEFAULTs,
  identity ownership, triggers, RLS policies, and grants invisible to the connecting
  role are not preserved.

## ClickHouse table engines

By default apitap creates ClickHouse destinations as a plain `MergeTree`. When your
pipeline's semantics live in the engine — `FINAL` dedup on a `ReplacingMergeTree`,
replication on a cluster — pick it at the call site:

```python
apitap.transfer(
    PG, CH,
    table="etl.account_v",
    dest_table="raw_account",
    mode="append", cursor="id",
    engine="ReplicatedReplacingMergeTree(ins_dt)",   # any MergeTree-family engine
    order_by="id",                                   # the Replacing dedup key
    on_cluster="my_cluster",                         # required for path-less Replicated*
)
```

How it works: data still streams into a local `MergeTree` staging table at full
speed; apitap then creates the final table with your engine and moves the parts
in with a metadata-only `ATTACH` before the atomic name swap. A `Replicated*` engine
fans those parts out to the other replicas from there.

Rules and behavior:

- Any **MergeTree-family** engine spelling is accepted (`MergeTree`,
  `ReplacingMergeTree(v)`, `Summing`/`Aggregating`/`Collapsing`/
  `VersionedCollapsing`/`Graphite`, each also as `Replicated*`). Non-MergeTree
  engines are rejected — the staging→ATTACH choreography needs part-based storage.
- `ReplicatedReplacingMergeTree(ins_dt)` **without ZooKeeper-path arguments**
  requires `on_cluster` (ClickHouse mints the unique `{uuid}` path only for
  ON CLUSTER DDL on Atomic databases) — recommended. Explicit paths work too, but
  `mode="replace"` into an **existing** explicit-path table is rejected: the
  shadow copy would collide on the path — use append, or drop the table first.
- Columns named in the engine arguments or `order_by` are declared **non-nullable**
  (ClickHouse requires it for version/sorting columns). An actual `NULL` arriving in
  one of them fails loudly rather than corrupting the stream.
- `on_cluster` requires a `Replicated*` engine — with a local engine the other
  replicas would get the table but never the data.
- With `mode="append"`, if the destination table **already exists**, it is the
  structural authority: apitap mirrors its structure and keys into staging and
  appends into it as-is, checking that the requested engine family/arguments and
  `order_by` agree with the table (a drifted dedup key errors instead of silently
  deduping wrong). Pre-creating the table yourself therefore remains fully
  supported — TTL, codecs, projections and any other DDL you own stay untouched.
  With `mode="replace"` (the default) the table is **rebuilt** with the requested
  engine and pre-existing DDL extras are replaced.
- `on_cluster` accepts single-shard clusters only — apitap loads one replication
  group and keeps its `_apitap_state` on the connected host. Appending via a
  different host later is safe (the watermark falls back to the data and a
  Replacing `FINAL` absorbs the bounded re-read) but keep a stable endpoint for
  exactly-once deltas.
- Engines whose merges rewrite rows (`Summing`/`Aggregating`/`Collapsing`/…)
  accept `mode="append"` only when the cursor is part of the sorting key —
  otherwise merges could move `max(cursor)` and poison the watermark.
- `mode="append"` + `ReplacingMergeTree(version)` + reading with `FINAL` gives you
  upsert-like semantics: re-delivered keys resolve to the row with the highest
  version. Pair it with an `updated_at` cursor to capture row updates.

## BigQuery destination

```python
apitap.transfer(
    "postgres://user:pass@host:5432/db",
    "bigquery://my-project/my_dataset?credentials=/path/service-account.json",
    table="public.events",
    mode="append", cursor="id",
)
```

- **Auth**: a service-account key file via `?credentials=` or the
  `GOOGLE_APPLICATION_CREDENTIALS` env var. The key is exchanged for a ~1h OAuth2
  token via the JWT-bearer grant; the private key never leaves the process.
  Needed roles: BigQuery Data Editor + Job User on the project/dataset.
- **Ingest path** (built for wall-clock, chosen per box): with 4+ pipes each
  pipe decodes Postgres **binary COPY** straight into **Parquet (ZSTD)**
  column chunks — no text round-trip, and BigQuery's fastest parse; on small
  boxes (<4 pipes) a leaner CSV+gzip transcode wins instead (typed builders
  cost more CPU than the half-core has). Both lanes stream into rotating
  resumable-upload **load jobs** (free; each worker loads its OWN staging
  table — BigQuery allows ~5 metadata updates/10s per table — sealed at
  ≥12 MiB and ≥6s so quotas can't trip). A single multi-source **copy job**
  (atomic, metadata-only, free) lands everything in the final table:
  `WRITE_TRUNCATE` for replace, `WRITE_APPEND` for append. The streaming
  `insertAll` API is never used — it bills per byte and its buffer is
  invisible to copies.
- **Parquet lane type notes**: exact `NUMERIC` as 16-byte decimals;
  `json`/`jsonb` land as **STRING** (BigQuery rejects Parquet loads into
  JSON-typed columns — the text is valid JSON; `PARSE_JSON` works on read);
  exotic types (arrays, ranges, `inet`, …) are rejected loudly — cast them
  in a source view. The CSV lane keeps the JSON column type.
- **Types** (Postgres route): int2/4/8 → INT64; `boolean` → BOOL;
  float4/8 → FLOAT64; `numeric(p,s)` → NUMERIC or BIGNUMERIC by precision
  (values are shipped as strings, so they stay EXACT — no double round-trip);
  unconstrained `numeric` → BIGNUMERIC, exact (a value beyond its 38
  fractional digits is refused, never rounded); `bytea` → BYTES; `date` →
  DATE; `timestamptz` → TIMESTAMP; `timestamp` → DATETIME; `json`/`jsonb`,
  `uuid`, `text` and everything else → STRING. The type depends on the
  source column only, never on the lane a run happened to take. MySQL's
  `binary`/`varbinary`/`blob`/`bit` → BYTES. Explicit schema — nothing is
  inferred. `?location=EU` pins the location when apitap creates the dataset.
- **Tables made before 0.65.0** keep their column types on append: a
  `boolean` an older release made INT64, a `bytea` it made STRING (its
  `\x`-hex text) and an unconstrained `numeric` it made FLOAT64 stay that way
  — the text lane fills them as before, and a binary-lane run that cannot is
  refused naming the remedy. A `mode="replace"` rebuilds the table with the
  0.65.0 types.
- **Incremental**: `mode="append"` with the `_apitap_state` watermark table in
  the dataset, exactly like the other destinations. The state MERGE runs right
  after the copy job commits (BigQuery has no cross-statement transaction);
  the effective watermark is `greatest(state, data max)`, so a crash between
  the two costs a bounded re-read, never a skip. `mode="merge"` is not
  supported yet.
- **Cost**: load and copy jobs are free. The billed queries are the
  watermark reads (`MAX(cursor)` scans one column of the destination and of
  the staged rows per incremental run) and the tiny state-row statements.
- **Append semantics**: BigQuery has no cross-statement transaction, so the
  state row lands right after the copy job. A crash between the two leaves
  the data ahead of the state — the next run's `greatest(state, data max)`
  watermark absorbs it (no skip, no duplicate). BigQuery tables don't dedup,
  so never point two pipelines at one destination table without the fan-in
  guard tripping first.
- **Every CDC write is fenced.** Each window's `MERGE`, its staging table and
  its watermark row go in one script whose first statement updates a per-run
  fence table, so what a drain writes is conditional on that drain still holding
  the table — and a script that overlaps a collector's claim rolls back whole
  instead of interleaving with the next owner.
- <!-- claim: bq.job-identity --> **The job id is the client's.** Every script a
  CDC run submits is submitted as `apitap_cdc_<uuid4 hex>`, so a retry of the same
  script finds the job BigQuery already has instead of starting a second one —
  and it adopts that job only when the query text is the one it submitted.
- <!-- claim: bq.multi-drain-one-dataset --> **Several drains can share the
  same dataset.** Each run fences its scripts on its own fence table and renews only
  its own lease rows, so a sibling's keeper never writes into another run's
  script, and a collected run's scripts roll back whole rather than interleaving.
- <!-- claim: bq.replica-rekey-toast --> **A key-changing UPDATE keeps its large
  values.** The staged row names the key it moved from, and the `MERGE` reads that
  row's untouched TOAST cells from there — the value the WAL never sent arrives
  with the row instead of as NULL.
- <!-- claim: bq.bulk-meets-cdc-lock --> **A bulk run meets a drain's
  announcement.** A `replace` / `append` / `merge` of a table a drain is holding
  is refused by type — `apitap.LockedError` — before a single load job is
  submitted, and the drain's lock is still listed afterwards. One cell of that
  claim has no leg on this rig:
  (a sandbox (no-billing) project is not exercised by the gate)

## Google Sheets source

```python
apitap.transfer(
    "gsheets://1BxiMVs0XRA5nFMdKvBdBZjgmUUqptlbs74OgvE2upms?credentials=/path/service-account.json",
    "postgresql://user:pass@host:5432/db",
    table="Class Data",          # a TAB name — quotes/spaces are fine
)
# or every tab at once (the multi-table machinery, same as databases):
apitap.transfer("gsheets://<id>?credentials=…", dst, schema="*")
apitap.transfer("gsheets://<id>?credentials=…", dst, tables=["Sheet1", "Q3 data"])
```

- **Model**: the spreadsheet is the database; its tabs are the tables. Row 1
  is the header row and becomes the column names (blank header cells become
  `col_N`; duplicate headers fail loudly — rename them in the sheet).
- **Auth**: the same service-account key flow as BigQuery (`?credentials=` or
  `GOOGLE_APPLICATION_CREDENTIALS`), read-only Sheets scope. **Share the
  spreadsheet with the service account's email** (viewer is enough) — that's
  how Google grants a robot access; sheets that are link-visible work without
  sharing.
- **Types**: every column arrives as **nullable TEXT**, rendered exactly as the
  sheet displays it (`FORMATTED_VALUE`). Sheets are untyped — a typed cast
  belongs in the destination, where it can fail loudly per value. Blank cells
  land as `NULL`.
- **Destinations**: all five — Postgres, ClickHouse, MySQL (`LOAD DATA` text
  lane), BigQuery, and GCS `format=parquet` (all-text columns land as
  STRING).
- **Modes**: `mode="replace"` only. Sheets carry no usable incremental cursor,
  so append/merge are refused loudly.
- **Paging**: rows stream in 10k-row pages (override with
  `APITAP_GSHEETS_PAGE_ROWS` if you hit per-request API limits). The Sheets API
  caps a spreadsheet at 10M cells, so a tab is always small by database
  standards — one pipe moves it.

## GitHub source (CSV files as tables)

```python
apitap.transfer(
    "github://apitap/apitap-lib/tests/data",   # repo directory
    "postgresql://user:pass@host:5432/db",
    table="people",                            # tests/data/people.csv
)
# every .csv under the directory at once, or an explicit list:
apitap.transfer("github://owner/repo/exports?ref=v2.1", dst, schema="*")
apitap.transfer("github://owner/repo", dst, tables=["users", "2026/orders"])
```

- **Model**: the repo (or one directory) is the database; every `.csv` under it
  is a table, named by its file stem (`exports/2026/users.csv` → `users`). Two
  files sharing a stem each get their directory-relative path as the table name
  instead (`archived/ecdc/full_data`, `archived/who/full_data`) — nothing
  collides, nothing blocks. Address a table by stem or by that relative path,
  always **without** `.csv` (the extension is refused — a `.` in a table name
  reads as a schema qualifier downstream, which is also why a file stem
  containing `.` fails loudly: rename the file). Row 1 is the header row
  (blank headers become `col_N`, duplicates fail loudly).
- **`schema=`** filters to one sub-directory (on a whole path segment:
  `schema="2026"` picks `2026/…`, never `2026-backup/…`); `"*"` means every
  table.
- **Ref**: `?ref=` pins a branch, tag, or commit SHA; default is the repo's
  default branch. Pinning a SHA gives perfectly reproducible loads.
- **Auth**: set `GITHUB_TOKEN` (or `GH_TOKEN`) for private repos; it also lifts
  the API rate limit (60/h anonymous → 5,000/h). The token rides only in the
  Authorization header — never put it in the URL.
- **Types**: every column arrives as **nullable TEXT** exactly as written in
  the file — a typed cast belongs in the destination. An empty field is `NULL`;
  a short row NULL-pads its missing trailing fields; a row with MORE fields
  than the header is refused loudly (silently dropping fields is data loss).
  Parsing is RFC-4180: quoted fields, embedded commas/newlines, `""` escapes.
- **Destinations**: all five — Postgres, ClickHouse, MySQL, BigQuery, and GCS
  `format=parquet`. Files stream — size never bounds memory.
- **Modes**: `mode="replace"` only (files carry no usable cursor).

## GitHub API source (the project as tables)

```python
apitap.transfer("github+api://apitap/apitap-lib", pg_url, table="issues")
apitap.transfer("github+api://owner/repo", ch_url, schema="*")   # every entity
# incremental — only issues updated since the watermark travel:
apitap.transfer("github+api://owner/repo", pg_url, table="issues",
                mode="merge", cursor="updated_at")
```

- **Tables**: `issues` · `pull_requests` · `commits` · `stargazers` ·
  `releases` · `issue_comments` · `workflow_runs` · `branches` · `tags` ·
  `labels`. Each ships a curated TYPED column set (ids/counts as int8, flags
  as bool, times as timestamptz, labels as jsonb) **plus a `raw` jsonb column
  with the whole API object** — nothing the API returned is lost, and the
  schema is declared, not inferred. The issues endpoint's interleaved PRs are
  filtered out (they live in `pull_requests`).
- **Incremental**: `issues` and `issue_comments` (`cursor="updated_at"`) and
  `commits` (`cursor="committed_at"`) sync incrementally — their APIs filter
  server-side with `since=`. `mode="merge"` (Postgres dests) also carries
  edits; entities without a server-side filter refuse incremental loudly.
- **Auth**: `GITHUB_TOKEN`/`GH_TOKEN` — required for private repos **and for
  `stargazers`** (its `starred_at` media type is auth-only), and lifts
  the API rate limit from 60 requests/hour to 5,000 (a page is 100 rows, so
  that's ~500k rows/hour of headroom).
- **Destinations**: all five — Postgres, ClickHouse, MySQL (typed: BIGINT /
  TINYINT(1) / DATETIME(6) / JSON), BigQuery, and GCS `format=parquet`.
- **Semantics you must know**: `commits` walks the DEFAULT branch's history,
  and `since=` filters on the COMMITTER date — merging an old branch or
  cherry-picking introduces commits whose committer dates predate the
  watermark; incremental will not see them (a `replace` run repairs). GitHub
  caps `workflow_runs` and `stargazers` listings at their newest 40,000 rows
  — server-side, for every client. Update-prone entities are safest as
  `mode="merge"` from the first run.

## GCS destination (CSV & Parquet files)

```python
apitap.transfer(
    "postgres://user:pass@host:5432/db",
    "gcs://my-bucket/exports?format=parquet&credentials=/path/service-account.json",
    table="public.events",
)
```

- **Layout**: `format=csv` (default) writes ONE gzipped object per table —
  `<prefix>/<table>.csv.gz`, header row included. Workers stream their own
  staging parts and finalize COMPOSES them server-side, so the final object
  appears atomically (readers never see a partial file). `format=parquet`
  writes the columnar convention instead: `<prefix>/<table>/part-<gen>-NNNNN.parquet`
  (ZSTD), one part per pipe, each publish under a new `<gen>` — parts can't
  be concatenated, so the directory swap is per-object (each file lands
  atomically; the set is not a transaction). Read it as `part-*.parquet`.
  A publish that fails midway removes the parts it added, so the previous
  generation stays whole; if a previous part cannot be deleted after the new
  ones land, the run fails naming it (readers would see both).
- **Auth**: the same service-account flow as BigQuery (`?credentials=` or
  `GOOGLE_APPLICATION_CREDENTIALS`); the key needs `storage.objectAdmin` on
  the bucket.
- **CSV semantics**: unquoted-empty = NULL, quoted `""` = empty string;
  values holding a delimiter, quote, or newline are quoted with `""` doubling
  — the same dialect the BigQuery lane ships, readable by every CSV parser.
- **Types** (Parquet): the BigQuery Parquet lane's mappings — exact decimals,
  microsecond timestamps, real int/float/bool/date types; exotic columns
  (arrays, ranges, `inet`, …) are refused loudly — cast in a source view or
  use `format=csv`.
- **Modes**: `mode="replace"` only; the 0-row guard leaves the destination
  untouched when the source is empty. Works with `tables=`/`schema=` multi.
  Switching `format=` re-points the table: the other format's previous output
  is swept on the next successful run.
- **Limits**: `format=csv` takes at most 31 pipes (GCS composes header + one
  part per pipe, 32-object cap — auto-parallel never exceeds 8); a
  single-NULLABLE-column table is refused on the CSV lane (a NULL row would be
  a blank line, which CSV readers silently drop — use Parquet). A Parquet
  finalize interrupted mid-rename can leave old and new parts mixed until the
  next successful run.

## S3-compatible destination (Parquet files)

```python
apitap.transfer(
    "postgres://user:pass@host/db",
    "s3://my-bucket/lake?format=parquet&endpoint=http://127.0.0.1:9000"
    "&access_key_id=…&secret_access_key=…",
    table="public.events")
```

- **Works with**: AWS S3, MinIO, Cloudflare R2, and the S3-compatible object
  storage at OVH/Scaleway/Hetzner. An explicit `endpoint=` selects path-style
  addressing (what MinIO and friends expect); without it, requests go to
  `https://{bucket}.s3.{region}.amazonaws.com`.
- **Auth**: `access_key_id`/`secret_access_key`(/`session_token`) URL params
  beat the `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY`/`AWS_SESSION_TOKEN`
  env vars. `region=` defaults to `AWS_REGION`, then `us-east-1`. Requests are
  SigV4-signed; no AWS SDK involved.
- **Layout**: workers stream S3 multipart uploads into
  `{prefix}{table}__apitap_staging/<run>/part-NNNNN.parquet`, then finalize
  copies parts to `{prefix}{table}/part-<gen>-NNNNN.parquet` (a new `<gen>`
  per publish; read the directory as `part-*.parquet`) and deletes the
  previous generation (only apitap `part-…parquet` names are ever deleted).
  The live names are never overwritten: a copy failing midway removes what
  it added and the previous generation stays whole; a previous part that
  will not delete fails the run, naming it. Readers see both generations
  for the length of those deletes. A part over 5 GiB is copied in ranges
  (UploadPartCopy).
- **Format**: `format=parquet` only for now (ZSTD, same typed encoder as the
  BigQuery lane). `format=csv` returns when an S3-side concat lands.
- **Modes**: `mode="replace"` only — objects have no upsert. For incremental,
  use the [Iceberg destination](#apache-iceberg-destination), where append is
  a snapshot commit.

## Apache Iceberg destination

```python
apitap.transfer(
    "postgres://user:pass@host/db",
    "iceberg://catalog-host:8181/my_namespace?warehouse=my-wh"
    "&endpoint=http://127.0.0.1:9000&access_key_id=…&secret_access_key=…",
    table="public.events", mode="append")
```

- **Works with**: any Iceberg **REST catalog** — Lakekeeper, Apache Polaris,
  Nessie, AWS Glue's REST endpoint, Cloudflare R2 Data Catalog, S3 Tables —
  over S3-compatible object storage (the catalog's table `location` must be
  `s3://…`). The URL host is the catalog; `endpoint=` is the object store
  (MinIO et al., path-style), with the same credential story as `s3://`.
- **URL params**: `warehouse=` (passed to `GET /v1/config`; required by
  multi-warehouse catalogs like Lakekeeper), `base=` (path prefix for
  catalogs served under one, e.g. `base=catalog` for Lakekeeper), `token=`
  (bearer for the catalog), `tls=0/1` (defaults: http for loopback hosts,
  https otherwise), plus `endpoint=/region=/access_key_id=/…` for storage.
- **All three modes are real Iceberg semantics**:
  - `replace` → an **overwrite snapshot**. Old snapshots survive — time
    travel keeps working; readers flip atomically at the catalog commit.
  - `append` → an **append snapshot** carrying the previous manifests plus
    the delta's data files.
  - `merge` → a **row-delta snapshot** (merge-on-read upsert):
    <!-- claim: memory.iceberg-merge-flat --> the delta's merge-key values land
    as one equality-delete file per data file, streamed row group by row group
    and committed in the same snapshot; memory does not grow with the delta.
    Single-column integer/text/uuid keys for now.
- **State lives in the table**: the cursor watermark is written as table
  properties (`apitap.watermark.<source>` + `apitap.watermark-cursor.<source>`)
  **in the same catalog commit as the data** — transactional, queryable, no
  local state files. A replace clears all watermark state; the next
  incremental run **bootstraps from the destination's own parquet footer
  statistics** (a few KB of ranged GETs), which also means apitap can pick up
  incremental sync on an Iceberg table it never wrote — Spark/Trino/pyiceberg
  output included. Since 0.57.0 switching the cursor column on a table that
  already carries a watermark refuses, instead of quietly re-bootstrapping from
  the data under the new column's maximum; clear that table's watermark
  properties first.
- **Files**: parquet (ZSTD), field ids conformed to the table schema's own
  ids, one file per pipe under `{location}/data/`. Table maintenance
  (snapshot expiry, compaction) stays with your catalog/engine.
- **Encodings**: each column gets a dictionary when it pays (judged on the
  first row group: at most one distinct value per five), otherwise PLAIN —
  pages every Parquet reader handles. Decimals follow the Iceberg spec's
  Parquet mapping (INT32 for precision ≤ 9, INT64 for ≤ 18, else the
  narrowest FIXED).
- **`int_encoding=delta`** (opt-in URL param; default `plain`): integer,
  date, timestamp and decimal columns that take no dictionary are written
  DELTA_BINARY_PACKED — for sequential ids and timestamps several times
  smaller and cheaper to write. **Reader requirement:** Spark and Flink read
  these pages only with Iceberg ≥ 1.10 when vectorized reads are on (their
  default); older runtimes fail on such files. DuckDB, pyiceberg and pyarrow
  read them. Only `plain` and `delta` are accepted; anything else is refused
  before a byte moves. CDC (`log_based`) windows honour it too.
- **Scope**: format-version 2 tables; single-level namespaces; concurrent
  writers are handled by requirement-checked commits with 3 retries.

### Try it locally in five minutes

A full Iceberg lakehouse on one machine — MinIO for storage, Apache's REST
catalog fixture in front of it:

```bash
docker network create lake
docker run -d --name minio --network lake -p 9000:9000 \
  -e MINIO_ROOT_USER=admin -e MINIO_ROOT_PASSWORD=adminadmin \
  minio/minio server /data
docker exec minio mc alias set m http://127.0.0.1:9000 admin adminadmin
docker exec minio mc mb m/lake
docker run -d --name icecat --network lake -p 8181:8181 \
  -e CATALOG_WAREHOUSE=s3://lake/wh \
  -e CATALOG_IO__IMPL=org.apache.iceberg.aws.s3.S3FileIO \
  -e CATALOG_S3_ENDPOINT=http://minio:9000 \
  -e CATALOG_S3_PATH__STYLE__ACCESS=true \
  -e AWS_ACCESS_KEY_ID=admin -e AWS_SECRET_ACCESS_KEY=adminadmin \
  -e AWS_REGION=us-east-1 \
  apache/iceberg-rest-fixture:latest
```

Then every mode is one call:

```python
import apitap

ICE = ("iceberg://127.0.0.1:8181/analytics?endpoint=http://127.0.0.1:9000"
       "&access_key_id=admin&secret_access_key=adminadmin")

# 1) full load — creates namespace + table, commits an overwrite snapshot
apitap.transfer("postgres://user:pass@host/db", ICE, table="public.events")

# 2) nightly increment — only rows past the last watermark move
apitap.transfer("postgres://user:pass@host/db", ICE, table="public.events",
                mode="append")

# 3) upsert a delta by primary key (rows whose updated_at advanced)
apitap.transfer("postgres://user:pass@host/db", ICE, table="public.events",
                mode="merge", cursor="updated_at")
```

Read it back from anything that speaks Iceberg — DuckDB for instance:

```sql
INSTALL iceberg; LOAD iceberg;
SET s3_endpoint='127.0.0.1:9000'; SET s3_access_key_id='admin';
SET s3_secret_access_key='adminadmin'; SET s3_use_ssl=false; SET s3_url_style='path';
SELECT count(*) FROM iceberg_scan('s3://lake/wh/analytics/events/metadata/<latest>.metadata.json');
```

(The `<latest>` metadata path comes from
`GET http://127.0.0.1:8181/v1/namespaces/analytics/tables/events` →
`metadata-location`.) For production, point the same URL at Lakekeeper,
Polaris, Nessie, Glue or R2 — only `warehouse=`/`base=`/`token=` change.

## Batch CDC: `mode="log_based"`

Everything the WAL saw — inserts, updates (primary-key changes included),
deletes, TRUNCATEs — delivered to the destination in scheduled batch runs,
without a daemon. One call, every run:

```python
apitap.transfer(
    "postgres://user:pass@src/db",     # needs wal_level=logical
    "postgres://user:pass@wh/db",
    table="public.orders",
    mode="log_based",
)
```

- **First run** creates a logical replication slot (`pgoutput`) and
  bootstraps with a full load **pinned to the slot's exported snapshot** —
  the load and the slot see the exact same instant, so the handoff has no
  gap and no duplicates by construction.
- **Every later run** drains the slot from the last committed LSN to a
  stop-line captured at run start, collapses the window per primary key
  (an update that changes the PK becomes delete+insert; insert-then-delete
  nets out; the last write wins), and applies it set-based: clear the
  touched keys, bulk-insert the final row images, replay the small ordered
  residue — **together with the LSN watermark**. Only after that is
  Postgres told the WAL may be discarded — a crash at any point replays
  idempotently, never skips. How the apply-plus-watermark lands is
  per-engine: Postgres and MySQL commit it in one transaction
  (`_apitap_state`); Iceberg commits equality deletes + data files + the
  watermark property in **one snapshot**; ClickHouse (no transactions)
  applies an idempotent window — lightweight `DELETE` join, plain
  `INSERT`, state row written last — so a replay converges.
- **Bounded memory**: the drain applies in windows sized off the cgroup
  memory limit and stops only at transaction boundaries — a 2M-event
  backlog replays in a 0.5-cpu / 44 MB container at a 33 MB peak (measured;
  104 windows). One giant transaction still buffers whole: pgoutput ships
  a transaction only after its commit.
- **Scheduling**: run it from cron/Airflow at any cadence; the call is
  identical every time. An overlapping run is refused before a row moves — by
  the destination guard on Postgres, MySQL, ClickHouse and BigQuery (0.56.0+),
  and on a Postgres source also by the slot showing active. Into Iceberg only
  the slot check applies: Iceberg drains are unguarded, so one drain per Iceberg
  table is the scheduler's job. A paused schedule loses nothing — Postgres
  retains WAL on the slot until the next run confirms (guard runaway retention
  with `max_slot_wal_keep_size`). If you retire a schedule, drop its slot:
  `SELECT pg_drop_replication_slot('apitap_…')`.
- **TRUNCATE, in order**: <!-- claim: truncate.reaches-dest --> a source
  `TRUNCATE` is applied in order on every destination — every engine the WAL or
  binlog saw it on empties the table and moves the watermark in the same run that
  read it. <!-- claim: truncate.only-window --> A window with no rows after it
  still applies: a TRUNCATE is often the only event a window carries, and it
  travels with the table's own layout. On a ClickHouse destination it is applied
  as a lightweight row delete, so its cost is proportional to the table; on MySQL
  it stays a real `TRUNCATE` — O(1), applied under the fence: the lease row is
  renewed while it is held, and the statement's implicit commit publishes that
  renewal as it begins.
- <!-- claim: state.cross-lane-refusal --> **One table, one lane.** `append` /
  `merge` on a table a drain owns, and `log_based` on a table a cursor run owns,
  are refused on every destination (Postgres, MySQL, ClickHouse, BigQuery,
  Iceberg) rather than sharing one `_apitap_state` row and quietly re-bootstrapping
  each other; a cursor switch on an Iceberg table refuses for the same reason
  instead of re-bootstrapping from the data's own footer statistics.
- <!-- claim: my.gtid-destination --> **A GTID-enforced MySQL destination** is
  supported, statement-based binlogs included: the temporary twins the apply
  needs are created before the fenced transaction opens, which is the only shape
  `enforce_gtid_consistency=ON` accepts, so every window — updates, deletes, a
  `TRUNCATE` — is applied and `@@gtid_executed` advances.
- **TOAST, handled**: an UPDATE that leaves a TOASTed column untouched
  omits that value from the WAL; those rows apply as column-masked UPDATEs
  so the destination's large values survive. Verified in the e2e suite
  with 200 KB values. An UPDATE that ALSO changes the primary key moves the
  row rather than deleting and rewriting it — deleting first would throw away
  the value the WAL never sent.
- **Partitioned tables, handled**: name the parent. apitap creates its
  publication with `publish_via_partition_root`, so changes arrive under the
  parent's name however many leaf partitions they came from, and a partition
  attached later flows on the next drain with no re-bootstrap. Needs
  PostgreSQL 13 or newer, which is where that option arrived; an older server
  is refused up front with the reason rather than replicating nothing.
- **Requirements, checked loudly**: `wal_level=logical`; the table needs a
  primary key (its replica identity); `REPLICA IDENTITY NOTHING` and
  key columns outside the replica identity fail with the exact `ALTER
  TABLE` to run.
- **TLS on the replication connection**, with libpq's own `sslmode` meanings:

  | `sslmode` | what happens |
  |---|---|
  | `disable` | never encrypted |
  | `prefer` (default) | TLS attempted; if the server refuses, the run continues in cleartext **and says so** in its progress output |
  | `require` | TLS mandatory, certificate **not** verified — libpq means the same, and most managed Postgres presents a self-signed certificate |
  | `verify-full` | TLS mandatory, chain checked against the bundled trust anchors, hostname checked against the certificate |

  `verify-ca` is refused by name: it verifies the chain while skipping the
  hostname, which this client cannot express, and silently mapping it to
  either neighbour would be weaker or stricter than what was asked for.

  **A private CA**: point `sslrootcert=` at its PEM file. libpq's meaning
  applies — naming a root REPLACES the bundled trust anchors rather than
  adding to them, because a private CA is the whole reason to name one. A file
  with no `CERTIFICATE` block is refused rather than accepted as an empty
  trust store, which would verify nothing while looking like it verified.

  `sslcert`/`sslkey` (client-certificate authentication) are **not** supported
  on the replication connection and are refused by name rather than dropped —
  the bulk modes' lane does support them.
- **Scope today**: Postgres, MySQL and MariaDB sources → **Postgres,
  ClickHouse, MySQL, BigQuery and Iceberg** destinations. Iceberg needs a single-column primary key
  (equality-delete files are single-key), and the parquet lane's bytea
  restriction applies there as everywhere else. BigQuery lands each window in a
  staging table and applies one `MERGE` — it needs a project with billing
  enabled (CDC uses row-level DML). Iceberg drains are not covered by the
  destination guard (bootstraps are).
- **Many tables, ONE slot**: a list of tables forms a slot GROUP — one
  publication, one drain pass per run, one snapshot-pinned bootstrap for
  every member, and the slot is confirmed only after the whole group
  committed:

  ```python
  apitap.transfer(src, dst, tables=["orders", "customers", "items"],
                  mode="log_based")
  ```

  Every member lands at the SAME LSN each window (separate slots would
  leave each table at its own moment), one slot carries the WAL-retention
  risk instead of N, and the per-run fixed cost is paid once — measured
  22% faster than three separate slots on an identical 3×220K-event
  workload, with the gap growing as tables multiply
  ([the ledger](../benchmarks/logbased-cdc.md)). Quiet tables advance
  their watermark with the group. Changing the group's membership is a
  NEW slot — the run refuses loudly until the old state is cleared. A
  group fails as a unit: nothing is confirmed past a window every member
  committed.
- **A mode per table, one call**: pass a dict —

  ```python
  apitap.transfer(src, dst, tables={
      "orders":    "log_based",   # CDC — shares one slot with customers
      "customers": "log_based",
      "events":    "append",      # bulk modes ride the shared-budget pipeline
      "dim_date":  "replace",
  })
  ```
- **Sizing, measured** (650K-event catch-up, all row-matched): 12.0 s at
  0.5 vCPU / 256 MB — vs ape-dts 22 s and pipelinewise 227 s under the
  same cap. The 44 MB tier replays a 2.1M-event backlog at a 33 MB peak.
  Budget one transaction's whole row data in RAM: a single 500K-row
  transaction measured a 307 MB peak (needs the 512 MB tier); normal-sized
  transactions fit the smallest containers.

### MySQL and MariaDB sources (binlog)

Same call, same guarantees. The capture plane underneath is the binary
log instead of the WAL, and the watermark is a `file:position` instead of an LSN:

```python
apitap.transfer(
    "mysql://user:pass@src:3306/shop",      # MySQL 5.7/8.0 or MariaDB 10.x
    "clickhouse+https://user:pass@wh:443/analytics",
    table="bank_transfer",
    mode="log_based",
)
```

- **Server settings, checked before anything moves**: `log_bin=ON`,
  `binlog_format=ROW`, and `binlog_row_image=FULL`. The last one matters more
  than it looks: `MINIMAL`/`NOBLOB` omit the primary key and unchanged columns
  from the after-image, so an UPDATE cannot be tied back to a row — that is
  wrong data rather than an error, which is why apitap refuses instead of
  guessing. MySQL's `binlog_transaction_compression` and MariaDB's
  `log_bin_compress` are refused for the same reason: those are binlog
  encodings apitap does not decode.
- **Reading from a replica** (the usual case — you do not point CDC at the
  primary): the replica needs `log_slave_updates=ON`, or its binlog never
  contains the primary's changes.
- **TLS**, with MySQL's own `ssl-mode` meanings — a URL that works in the
  `mysql` client means the same here:

  **Since 0.55.1 the default depends on the host.** A URL with no `ssl-mode`
  reaching a **non-loopback** host gets `verify_identity` — TLS, chain and
  hostname checked. Only `localhost`, `127.0.0.0/8` and `::1` written
  literally in the URL keep the old cleartext default, because a database on
  this machine is a deliberate local choice and a bench rig should not need a
  certificate. Before 0.55.1 a plain `mysql://user:pw@prod-host/db` sent the
  password and every row in clear and said nothing, which is not a default a
  tool can call production-ready. If a server genuinely has no TLS, say
  `?ssl-mode=disabled` — the connection error names that opt-out verbatim.

  | `ssl-mode` | what happens |
  |---|---|
  | *(absent, loopback host)* | never encrypted — the same as `disabled` |
  | *(absent, any other host)* | the same as `verify_identity` **(0.55.1+)** |
  | `disabled` | never encrypted |
  | `preferred` | TLS if the server offers it; if not, the run continues in cleartext, and **says so**. No longer what an absent mode means |
  | `required` | TLS mandatory, certificate **not** verified — MySQL means the same, and every default install presents its own auto-generated self-signed certificate |
  | `verify_identity` | TLS mandatory, chain checked against the bundled trust anchors, hostname checked against the certificate |

  `verify_ca` is refused by name (chain without hostname is not something this
  client can express), and it is refused at EVERY entry point — so a URL
  cannot work for `mode="replace"` and fail for `mode="log_based"`.

  One thing worth knowing: if the server wants **full** `caching_sha2_password`
  authentication — which sends the password itself — apitap refuses to do that
  over `required`, because encryption without verification stops a listener but
  not an impostor. Use `verify_identity` there.

  A MySQL **destination** takes the same `ssl-mode=` spellings, with one
  difference: `preferred` is refused, because the destination client connects
  with TLS or without it and has no attempt-and-fall-back to offer — a mode
  that cannot be honoured is said out loud rather than silently resolved to
  one of its neighbours. `verify_ca` IS available there (the destination client
  can check a chain without the hostname; the fast source plane cannot).
- **Grants**: the connecting user needs `REPLICATION SLAVE`, `REPLICATION
  CLIENT` and `SELECT` — `SELECT` because the first run bootstraps a full load,
  the replication grants because every later run attaches as a replica.
- **MariaDB is not "MySQL-compatible" on this wire, and apitap speaks its
  dialect**: 10.x still writes the v1 rows events MySQL retired in 5.6, opens
  each transaction with a GTID event instead of a `BEGIN` statement,
  interleaves `ANNOTATE_ROWS` frames, and answers `SHOW MASTER STATUS` with
  four columns instead of five. All four are handled; nothing about the call
  changes.
- **Types the binlog does not send as text**: `ENUM` arrives as a member
  index, `SET` as a bitmask, `BIT` as raw bytes, `TIME` as a sign-biased
  integer. A full load reads the same columns through a `SELECT` and gets the
  text you would see in a client, so a decoder that wrote the number would
  leave one column holding `3` on rows CDC touched and `shipped` on rows it
  did not — no error anywhere. apitap resolves the labels from the source
  catalog on every drain, so a member added mid-stream lands as its label, and
  a value with no label stops the run instead of writing the index.
- **MySQL `JSON` columns are refused in `log_based`, MariaDB's are not.**
  MySQL stores JSON as a binary envelope and ships that envelope in the
  binlog, while the bootstrap writes the document as text; apitap cannot yet
  render the envelope, so it refuses the table by name rather than write bytes
  where a document belongs. Use `mode="replace"`/`"append"` for those tables,
  or store the document in a text column. MariaDB is unaffected — there `JSON`
  is an alias for `LONGTEXT` and arrives as text.
- **A watermark belongs to ONE server, and apitap checks that it still is.**
  A binlog `(file, position)` is only meaningful on the server that wrote it,
  and nothing in a connection URL says which server answered — a promoted
  replica, a restored backup and a DNS record moved during a failover all look
  identical from the client side. apitap records the source server's identity
  (`@@server_uuid`, or `@@server_id` on MariaDB) next to the watermark on the
  first run and refuses to resume against a different one. If the source really
  did move, clear that table's state rows on the destination and re-run, which
  bootstraps it against the new server.
- **An event apitap does not understand stops the run — it is never skipped.**
  A skipped binlog event is data that silently never arrives, so the reader
  refuses and names the event code (MySQL 8's partial-JSON row events,
  compressed rows, and `INCIDENT` — the master's own admission that it lost
  events — all land here). Please report any code you hit.

### Parallel slots: `slots=N`

Postgres decodes each replication slot inside one walsender process, and
that process pegs a single core. Past a certain rate the bottleneck is not
apitap but the server's own decoder. `slots=N` splits a multi-table group into
N deterministic sub-groups, each with its own slot, drained concurrently:

```python
apitap.transfer(src, dst, tables=tables, mode="log_based", slots=8)
```

- The split is by sorted table name into contiguous chunks, so the same
  argument always produces the same grouping. **Changing `N` renames the slots**
  — the run refuses loudly rather than silently starting fresh slots and losing
  the WAL the old ones were holding.
- Each group keeps every guarantee a single group has: snapshot-pinned
  bootstrap, atomic apply-with-watermark, group-wide confirmation. The groups are
  <!-- claim: slots.groups-independent --> independent — each holds its own
  tenure over its own members, so one group's lease, guard and keeper never
  touch another's, and a table whose peer group is slow or evicted does not hold
  up the rest. Tables in *different* groups are no longer at the same instant as
  each other — that is the trade you are making for the throughput.
- The memory budget is divided by `N`, so peak RSS does not scale with slots.
- Measured on a 44-core Postgres, 100 tables, 100M changes per round:
  178K/391K/443K/476K changes per second at `N=1/4/8/16`. The knee is at 4–8;
  going 8→16 bought 7.5% for twice the source CPU. One Postgres tops out around
  **28.6M changes/minute** no matter the slot count — past that you shard the
  source, not the slots ([the ledger](https://github.com/apitap/apitap-lib/blob/main/benchmarks/gcp-cdc-100tables.md)).
- Single-table transfers and the bulk modes reject `slots` — it is a
  group-drain knob, and silently ignoring it would be a lie.

### `changelog=True` — the destination as an audit trail, not a replica

By default the destination is a replica: apitap folds each window to one
final image per key and updates the table in place. Pass `changelog=True` and it
becomes an append-only log. Every operation the WAL (or binlog) saw
is INSERTed, nothing is ever updated or deleted, and a companion
`<table>__current` view derives the current state.

```python
apitap.transfer(
    "postgres://user:pass@src/db",
    "clickhouse://user:pass@wh:8123/analytics",   # or bigquery://project/dataset
    table="public.orders",
    mode="log_based",
    changelog=True,
)
```

The destination table gains four columns:

| column | meaning |
|---|---|
| `_apitap_op` | `I` insert · `U` update · `D` delete · `T` truncate · `B` the bootstrap baseline |
| `_apitap_lsn` | the window's START LSN — the watermark it was drained FROM (binlog position for MySQL sources) |
| `_apitap_seq` | order within the window's stamp; <!-- claim: changelog.seq-continuation --> it continues (never restarts) above rows an older version wrote at the same stamp |
| `_apitap_at` | when the window landed (the partition/retention key) |

- **Every operation is kept.** Three updates to one key land three rows, not
  one. That is the whole point: the replica path's collapse is lossless about
  *state* but throws away *history*.
- **`<table>__current` = the replica.** Latest record per key by the pair
  `(_apitap_lsn, _apitap_seq)`, keys whose newest record is `D` dropped, and
  everything at or below the newest `T` dropped first. Query the view and you
  get exactly what `changelog=False` would have written.
- **A PK-changing update is two records** — a `D` on the old identity, then a
  `U` on the new one — so the old key really disappears from `__current`.
- **Name the column, and that's it.** `partition_by` takes a column name and
  means MONTHLY on that column, identically on both engines:

  ```python
  apitap.transfer(src, dst, table="orders", mode="log_based", changelog=True,
                  partition_by="created_at")
  ```

  When each table in a group has its own time column, pass a **dict** — same
  spelling, one entry per table:

  ```python
  apitap.transfer(src, dst,
      tables=["orders", "events", "audit"],
      mode="log_based", changelog=True,
      partition_by={"orders": "created_at", "events": "occurred_at"})
      # "audit" isn't listed → monthly on _apitap_at, the default
  ```

  Keys match the name you passed, the resolved `schema.table`, or the bare name —
  `"orders"` and `"public.orders"` are interchangeable. Every member's clause is
  checked against that table's real columns **before anything is bootstrapped**,
  so a column only some tables own is refused with nothing written instead of
  half-building the group.

  Need something other than a month? On ClickHouse any value that isn't a plain
  column name is used as a **verbatim expression** — `"toStartOfWeek(ts)"`,
  `"(toYYYYMM(ts), region)"`. BigQuery partitions on a column, so it takes column
  names only.
- **Partitioning is by TIME, monthly by default**
  (`toYYYYMM(_apitap_at)` on ClickHouse, `TIMESTAMP_TRUNC(_apitap_at, MONTH)` on
  BigQuery). Monthly, not daily, because BigQuery caps the number of partitions
  per table: daily runs out in a decade or three, monthly in centuries, and a
  changelog is meant to outlive both. Override with `partition_by` /
  `order_by` — ClickHouse takes the expression verbatim, BigQuery takes a
  **column name** and emits the right `*_TRUNC` for its declared type (a
  non-time column is refused, not silently ignored; `order_by` maps to
  `CLUSTER BY` there). Both apply to multi-table runs.
- **Why it is cheaper.** ClickHouse never mutates, so no part rewrites.
  BigQuery never MERGEs, so a window costs a load job plus one
  `INSERT … SELECT` instead of a ~7.3 s MERGE job. BigQuery still needs a
  **billed** project either way — an `INSERT` is row-level DML, which sandbox
  projects reject.
- **`(_apitap_lsn, _apitap_seq)` identifies an event, and survives a replay.**
  A window CAN be applied twice — the append and the watermark are two
  statements on ClickHouse, and a group whose sibling table fails re-drains
  every member from the group minimum. The stamp is the watermark the window was
  drained FROM, which a re-drain reproduces exactly; before 0.56.0 it was the
  window's END, which a re-drain recomputes from whatever arrived since, so the
  same event came back under a different number every time and the pair could
  not be used to de-duplicate anything.

  On ClickHouse and BigQuery <!-- claim: changelog.rewind-refused --> a replay
  appends nothing twice: no `(_apitap_lsn, _apitap_seq)` pair is ever written
  twice and no event appears under two stamps, including a replay that is
  shorter than the original or omits a table. A replay whose position is behind
  an earlier append is refused with a message naming the rows to delete. A
  BigQuery table's `INSERT` and its own watermark row commit in one transaction —
  as of 0.56.0 the statement batcher can no longer split that pair across two.

  One consequence worth knowing: the FIRST window after a bootstrap starts at
  exactly the position that the bootstrap baseline (`_apitap_op = 'B'`) is
  stamped with — so a baseline row and that window's first event can share a
  stamp. `__current` breaks the tie in favour of the real change. If you read
  the raw log yourself, oldest first, put the baseline row before the change:
  `ORDER BY _apitap_lsn, _apitap_seq, _apitap_op != 'B'`.

  From Postgres, that position is the consistent point the snapshot was taken
  at. From MySQL and MariaDB it is not: the binlog position is read first, and
  the tables are copied after that. A change that arrives during the first copy
  can already be in a baseline row, and then come again as an `I`, `U` or `D`
  event. So at the start, the log can hold the same change twice, and a count of
  `I` events can be too high for that time. `__current` is not affected: it uses
  only the newest change of each key.
- **Scope**: analytical destinations only — ClickHouse and BigQuery. Postgres,
  MySQL and Iceberg destinations refuse `changelog=True` loudly rather than
  quietly hand back a replica.

## Reading into DataFrames: `apitap.read()`

One line from Postgres to Polars, at wire speed:

```python
import apitap

df = apitap.read("postgres://user:pass@host/db", table="public.orders").to_polars()
```

The engine runs the same parallel binary-COPY range pipes the transfer
routes use, decodes them into Arrow batches in Rust, and hands buffers to
Python zero-copy (a hand-rolled Arrow C stream — no pyarrow dependency in
the wheel). `pl.DataFrame(reader)`, `pa.table(reader)` and DuckDB consume
the same object via the Arrow PyCapsule protocol; `.to_arrow()` /
`.to_pandas()` are one call away.

- **Typed end to end**: int16/32/64, float32/64, bool, decimal128(p,s),
  date, timestamp µs (naive and UTC), text, bytea. uuid/jsonb and exotic
  types (arrays, enums, intervals, NUMERIC beyond 38 digits) arrive as
  text — every table reads.
- **Streams, never swallows**: batches decode when the consumer pulls
  (`pyarrow.RecordBatchReader.from_stream(reader)`), sized off the cgroup
  limit — 10M rows aggregate on 0.5 vCPU / 256 MB at a flat ~130 MB.
- **Order**: parallel pipes emit batches in nondeterministic order; pass
  `parallel=1` for source order, or sort the frame.
- Measured against the field ([benchmarks/read-showdown.md](../benchmarks/read-showdown.md)):
  10M rows → DataFrame in **14.7 s** vs connectorx 55.9 s vs
  `pandas.read_sql` 295 s.

## Durability

`durable=False` (Postgres destinations only) loads through an **UNLOGGED** staging
table — skipping WAL, the measured write bottleneck — and roughly halves destination
write cost (~-30% wall time at 10M rows). The tradeoff is explicit: the swapped-in
table *stays* unlogged, and PostgreSQL truncates unlogged tables during crash
recovery. Use it for rebuildable data, then optionally:

```sql
ALTER TABLE public.events SET LOGGED;   -- restore crash-durability after the load
```

## When a run does not finish

Every failure mode — process killed mid-transfer, connection cut, DDL during a
run, a schedule paused past the source's retention — has a measured answer in
[failure-modes.md](failure-modes.md): what state is left behind, and what to do.
The short version: re-running is the recovery, a killed run costs disk rather
than correctness, and the readers of your destination table never see a partial
load.

## Stopping a run on purpose

Schedulers stop jobs. Kubernetes evicts a pod, Airflow clears a run, an
operator restarts the service — all of them send SIGTERM first and SIGKILL a
few seconds later.

A `mode="log_based"` run takes the first SIGTERM as a request to wind down. The
window in flight stops at the last complete commit, applies, and advances the
watermark; the process then exits 0 with a report of the rows it landed:

```
2026-08-19T05:45:25Z apitap done table=orders changes=70000 ... elapsed_s=1.5
```

Nothing is lost either way — a killed run was always safe, because the
watermark is written after the rows it covers and a replay is idempotent. What
the handler saves is the *work*: without it, everything the window had already
drained went back to the WAL to be read again on the next run.

A **second** SIGTERM is not absorbed. It restores the default disposition and
re-raises, so an operator who wants the process gone now gets it gone now. Once
to ask, twice to insist.

If your process installs its own SIGTERM handler, keep it — apitap calls
whatever was there before from inside its own, so `signal.signal` keeps
working. (Worth knowing why that is not automatic: CPython's handler only
*schedules* your Python function, which runs when the interpreter next reaches
the eval loop — during a transfer, that is after the run returns.)

For the two cases apitap deliberately will not touch — a `SIG_IGN`
disposition, or a handler installed with `SA_SIGINFO` — and for stopping a
transfer running on another thread, call `apitap.request_stop()`:

```python
t = threading.Thread(target=apitap.transfer, args=(SRC, DST),
                     kwargs={"table": "orders", "mode": "log_based"})
t.start()
...
apitap.request_stop()   # the current window lands, then the run returns
t.join()
```

One honest limitation while you are here: the progress counters are
process-global, so two transfers running concurrently in one process
interleave their numbers in the progress output — you cannot attribute a live
counter to one of them. The data each transfer lands is unaffected; only the
reporting mixes. Known, and deferred rather than fixed: run concurrent
transfers in separate processes if you need their progress apart.

**Only `mode="log_based"` does this.** A bulk `replace` / `append` / `merge`
run installs no handler and still dies on the first SIGTERM, because there is
nothing useful to land: a bulk load publishes at the swap, so a run stopped
halfway has produced no partial result to keep. That case is the killed-run row
in [failure-modes.md](failure-modes.md) — drop the staging table the next run's
error names, then re-run: nothing collects a bulk run's staging on its own,
because a timestamp cannot tell a crashed run from a slow one.

<!-- claim: graceful.stop-releases-lock --> Either way the wind-down
takes its lock back before the process exits — markers first, and only once every
one of them is observed gone do the scratch and the lease row go with them — so
the next run starts on a clean catalog instead of waiting out the TTL.

Set `APITAP_GRACEFUL_STOP=0` to turn all of this off and get the kernel
default back.

## Progress while it runs

A transfer that moves half a billion rows used to say nothing until it finished
or died. Now the engine reports what has actually moved, and it picks its shape
from where it is running — no flag needed.

**On a terminal**, one line, rewritten every 2 seconds:

```
apitap ▸ bank_transfer · 6,261,134 rows · 2.37 GB · ≈63% (est) · 844K/s · 0:08 · 32 pipes
```

**Everywhere else** — Airflow, Kubernetes, docker logs, cron — a plain
`key=value` line every 30 seconds, with no ANSI and no carriage returns, and
flushed per line so the log shows it *while* the job runs instead of at the end:

```
2026-08-17T06:48:41Z apitap progress table=bank_transfer rows=206656 bytes=8495323 rows_per_s=497554 bytes_per_s=20453727 elapsed_s=0.4 pipes=32
2026-08-17T06:48:42Z apitap done table=bank_transfer rows=1000000 bytes=413190127 rows_per_s=608954 bytes_per_s=251614149 elapsed_s=1.8 pipes=32
```

A multi-table run counts tables as well (`3/100 tables`), and a CDC run counts
changes and windows instead of rows (`cdc window 3 · 1,240,000 changes`).

| variable | default | effect |
|---|---|---|
| `APITAP_PROGRESS` | unset | `0`/`off` silences it; `json` emits one JSON object per line for Loki/Fluentd; anything else forces reporting on |
| `APITAP_PROGRESS_INTERVAL` | 2 s on a terminal, 30 s otherwise | seconds between lines — raise it for a DAG that runs for hours |

Three things the readout will not do, because a number that reads as fact has
to be one:

- **The closing line is the transfer's own count.** It is the same number
  `TransferReport.rows` carries, not a second tally that could disagree.
- **The percentage is marked `(est)`** because its denominator is the planner's
  row estimate (`reltuples`, `TABLE_ROWS`). A table that has never been analyzed
  has no estimate, and then there is no percentage — rather than a made-up one.
  It also never reads 100% before the run is over.
- **Live row counts exist where rows are actually decoded**: MySQL and MariaDB
  sources, the Postgres→ClickHouse binary transcode, the text lanes, and CDC.
  The raw binary COPY relay (Postgres→Postgres) deliberately does not parse
  tuples — that is exactly what makes it the fastest lane — so it reports bytes
  while running and the exact row count at the end. Bytes are always live,
  every route, because they are counted where every route meets its
  destination.

## Environment knobs

Every default is chosen from measurement; these exist for environments the
defaults cannot see. None of them change what lands — only how it gets there.

| variable | default | what it is for |
|---|---|---|
| `APITAP_CH_MAX_BODY` | unset (one request per pipe) | **ClickHouse behind a proxy.** Caps each HTTP request body; accepts bytes or a `K`/`M`/`G` suffix. |
| `APITAP_PG_BINARY` | auto | **Postgres CDC.** Asks the walsender for binary `pgoutput` and renders the text in apitap instead. Unset: on for ClickHouse lanes when every tracked column type has a renderer, text otherwise. `1` forces on, `0` forces off. |
| `APITAP_PROGRESS`, `APITAP_PROGRESS_INTERVAL` | auto | **Live reporting** — see [Progress while it runs](#progress-while-it-runs). |
| `APITAP_SLOT_WAL_WARN` | `4G` | **CDC.** How much retained WAL on the source turns the `slot.wal` gauge's warning on. The gauge itself is emitted every run regardless. |
| `APITAP_HTTP_CONNECT_TIMEOUT` | `15` (seconds) | How long a connection to an HTTP service (ClickHouse, BigQuery, GCS, S3, Iceberg, the GitHub/Sheets sources) may take to establish. |
| `APITAP_HTTP_READ_TIMEOUT` | unset (**off**) | Opt-in **total** deadline on an HTTP request, in seconds. Despite the name it is not a between-bytes timer: ClickHouse holds one request open for a worker's whole share of a load and sends nothing until the INSERT is done, so this clock runs against the entire load — a 120-second default here once killed every load longer than two minutes, which is why it ships off. Set it only where you *want* long requests to fail. |
| `APITAP_GRACEFUL_STOP` | `1` (on) | **CDC.** Set to `0` to go back to dying on the first SIGTERM instead of landing the window in flight — see [Stopping a run on purpose](#stopping-a-run-on-purpose). |
| `APITAP_LEASE_TTL_SECS` | `300` (clamped 30–3600) | **CDC.** How long a drain's claim on a destination table stays live after its last renewal, on the DESTINATION's clock. A drain killed outright leaves its `__apitap_lock` behind; runs inside this window are refused with `locked:`, and the first one after it collects the lock and resumes by itself. Lower it for a per-minute schedule (fewer wasted runs), raise it if your destination is slow enough that a renewal could be ten intervals late. It is not a timeout on anything a live run does: the renewal is a tenth of this, from a task that is not on the window path. |
| `APITAP_MEM_BUDGET` | the cgroup limit | **Shared containers.** The auto-sizing spends the whole limit on batches and pipes, so when something else in the container needs memory too, say what apitap may have. Plain bytes, or an `M`/`G` suffix. |

The connect deadline exists because a client with none waits forever: a peer
that accepts the connection and then stops reading leaves the request parked,
and a scheduled task that never fails and never finishes is worse than one that
errors. Once a transfer is streaming, a peer that vanished is detected by TCP
keepalive instead — the kernel probes an idle connection and errors the socket
when nobody answers — which tells "dead" apart from "slow" without putting a
wall clock on a legitimate long load. That is why the read deadline is opt-in
rather than defaulted. Zero and junk values fall back to the connect default
rather than disabling it, and leave the read deadline off.

### Alerting on a CDC run

Every `log_based` run emits a `slot.wal` gauge carrying the bytes of WAL the
replication slot is holding **on the source**. That number is the difference
between "a schedule paused" and "the source's disk filled up", so it is
emitted as a number rather than described in a sentence:

```json
{"ts":"…","event":"slot.wal","slot":"apitap_39578b09dc31","retained_bytes":56,
 "warn_at_bytes":4294967296,"over_threshold":false}
```

Alert on `retained_bytes`. Past `APITAP_SLOT_WAL_WARN` apitap also emits a
`transfer.note` explaining what to do about it — but the note is prose for a
human, and prose gets reworded; the gauge is the contract.

In `APITAP_PROGRESS=json` mode **every** line is a JSON object, warnings
included. That was not always true: the WAL warning used to be printed
directly to stderr, so the single most operationally important line was the
only one a log parser could not read.

### ClickHouse behind a reverse proxy (`413 Payload Too Large`)

A corporate ClickHouse is usually reached through nginx or an ingress, and those
cap request bodies — nginx's `client_max_body_size` defaults to **1 MB**. apitap
streams each pipe's data as ONE chunked request, so the whole table part counts
as a single body and the proxy answers `413` no matter how small the chunks are.
When you cannot raise the limit (staging you do not own, a shared ingress), cap
the body instead, and match `chunk_bytes` to it, because a request may only end
between whole rows:

```python
import os, apitap
os.environ["APITAP_CH_MAX_BODY"] = "512K"          # stay under the proxy's limit

apitap.transfer(SRC, "clickhouse+https://user:pass@ch.example:443/analytics",
                table="bank_transfer", mode="replace",
                chunk_bytes=256 * 1024)            # ≤ the cap
```

The loader then ends the current INSERT and opens another each time the cap is
reached. Correctness is unchanged (bulk loads still stage and swap atomically;
a CDC window still re-deletes its keys before re-inserting, so a failure between
requests replays cleanly), but you are paying one HTTP round-trip per cap's
worth of data — raising the proxy limit is still the faster answer when the
people who own it will do it. Set the cap smaller than the limit but larger than
`chunk_bytes`; if a single buffer cannot fit, apitap refuses and prints the
exact `chunk_bytes` to pass rather than sending an oversized body.

### ClickHouse clusters behind a load balancer (`on_cluster=`)

If the URL points at a balancer in front of several nodes, every request may
land on a different one. That breaks any multi-statement plan: apitap creates a
staging table, streams into it, then swaps it in. Node-local staging means the
`CREATE` and the `INSERT` can reach different servers, which surfaces as
`TABLE_ALREADY_EXISTS` or `UNKNOWN_TABLE` from a table you never touched. If
your database engine is `Atomic` (the default), DDL does not replicate on its
own.

Name the cluster and apitap makes every step cluster-wide:

```python
apitap.transfer(SRC, "clickhouse+https://user:pass@lb.example:443/analytics",
                table="bank_transfer", dest_table="bank_transfer_apitap",
                mode="replace",
                engine="ReplicatedMergeTree", on_cluster="my_cluster")
```

Staging DDL runs `ON CLUSTER` with your Replicated engine, so any node accepts
any insert; the swap is an `ON CLUSTER` exchange rather than a part attach; and
`_apitap_state` becomes `ReplicatedReplacingMergeTree` so the watermark is one
truth rather than one per node. Before reading or swapping, apitap waits for
every replica to have every part (`SYSTEM SYNC REPLICA ON CLUSTER`) — without
that wait, dropping the staging name cancels in-flight fetches and a replica
silently keeps a subset.

Two limits worth knowing: `mode="append"` with `on_cluster` is refused (its
finalize attaches parts on whichever node answers, which may be a replica
missing some), and an engine spelled with an explicit ZooKeeper path is refused
for staging — use the path-less spelling so ClickHouse mints a unique path per
table. Both refusals happen before any data moves.

### Binary `pgoutput` (`APITAP_PG_BINARY=1`)

Postgres text-encodes every tuple *inside* the walsender — the process that is
the per-slot ceiling. With this set, apitap asks for the binary form and renders
the Postgres text itself, moving that work off the server: **−8.9% walsender CPU
per million changes** measured on the same WAL drained twice. On by default for
ClickHouse lanes, but only when every tracked column's type has a binary
renderer: arrays, enums, domains, `interval`, `inet` and the like are not decoded
yet, so a group containing one streams text instead (a note says which type
OIDs). `APITAP_PG_BINARY=0` forces text everywhere; `=1` forces binary. Nothing
downstream changes either way; the digests matched 10/10 tables across 12.5M
rows before this shipped.

## Type mappings

### Postgres → ClickHouse (binary lane)

| Postgres | ClickHouse |
|---|---|
| `smallint` / `integer` / `bigint` | `Int16` / `Int32` / `Int64` |
| `real` / `double precision` | `Float32` / `Float64` |
| `numeric(p≤38, s)` | `Decimal(p, s)` — exact |
| `numeric` (no precision) | `Float64` (documented lossy) |
| `boolean` | `UInt8` |
| `date` | `Date32` |
| `timestamp` / `timestamptz` | `DateTime64(6)` / `DateTime64(6, 'UTC')` |
| `uuid` | `UUID` |
| `json` / `jsonb` / text types | `String` |
| anything else, or `numeric(p>38)` | text fallback lane → `String` / `Decimal(p≤76)` |

Nullable columns become `Nullable(T)`; the cursor column backs `ORDER BY`.

### MySQL → ClickHouse

| MySQL | ClickHouse |
|---|---|
| integer types (signed/unsigned) | `Int8..Int64` / `UInt8..UInt64` — lossless |
| `float` / `double` | `Float32` / `Float64` |
| `decimal(p≤38, s)` | `Decimal(p, s)` — exact |
| `decimal(p>38, s)` (up to 65) | `String` — exact text, no precision loss |
| `date` / `datetime` / `timestamp` | `Date32` / `DateTime64(6)` / `DateTime64(6,'UTC')` |
| `year` | `UInt16` |
| char/text/enum/set/json/time | `String` |
| binary/blob/bit | `String` (raw bytes) |

`TIMESTAMP` values are read in a UTC session, so they land as absolute instants.

### MySQL → Postgres (lossless by construction)

| MySQL | Postgres |
|---|---|
| `tinyint` / `smallint` / `int` / `bigint` | `smallint` / `smallint` / `integer` / `bigint` |
| unsigned variants | widened: `smallint`→`integer`→`bigint`; `bigint unsigned` → `numeric(20,0)` |
| `decimal(p, s)` up to `DECIMAL(65,30)` | `numeric(p, s)` — exact binary encoding |
| `datetime` / `timestamp` | `timestamp(6)` / `timestamptz(6)` (UTC) |
| `json` | `jsonb` |
| binary/blob | `bytea` |
| char/text/enum/set/time | `text` |

### Postgres → Postgres

The staging table mirrors the source's exact type spellings (`varchar(20)`,
`numeric(18,4)`, …) and the stream is the raw binary COPY bytes — byte-faithful for
every type Postgres can COPY, including extension types.

Unsupported source types fail **at probe time** with the type named — never mid-copy.

## Schema changes

There is nothing to configure: every transfer re-derives the schema from the
source. The staging table is built from a fresh catalog probe, so added columns,
dropped columns, renames, and type changes all propagate on the next run. The
destination is always an exact mirror of the source's current schema. (Tools that
append into existing tables need "schema evolution" machinery; replace semantics
make the problem disappear.)

Three honest caveats:

- **Dependent views (Postgres destinations)**: the atomic swap `DROP`s the old
  table, which Postgres refuses while a view depends on it. apitap checks for
  this **before copying anything** and refuses with the view's name, so a
  ten-minute load no longer dies at the last second. Drop and recreate the
  view(s) around the transfer, or use `mode="append"`/`"merge"`, which never
  drop the table.
- **Indexes, constraints and grants ARE carried over** (Postgres destinations).
  Staging is created bare — loading into a bare table and building indexes
  afterwards is faster — and the swap re-applies what the old table had:
  secondary indexes, `PRIMARY KEY`/`UNIQUE`/`FOREIGN KEY`/`CHECK`/exclusion
  constraints, and grants. Verified after every change: create an index and a
  `GRANT` on the destination, run `mode="replace"`, and both are still there.
  What is NOT preserved: column `DEFAULT`s and identity/serial ownership.
- Incremental sync (on the roadmap) will need real drift handling; today's
  replace-based behavior is documented here precisely so that design can be honest
  about the difference.

## Guarantees

- **Atomic** — readers of the destination never see a partial load; a mid-run
  failure leaves the previous table exactly as it was.
- **0-row guard** — an empty source never wipes an existing destination table.
- **Validated** — every route in the test suite is checksum-verified across engines
  at 10M rows before its numbers are published (see benchmarks/README.md).
- **Bounded memory** — a 256 MB container moves tables of any size.

## Current limitations

- Wheels: `manylinux_x86_64` (PGO-built and gated), `manylinux_aarch64`, and macOS `arm64` (`abi3`, Python ≥ 3.9), plus sdist (Alpine/`musl` builds from sdist with a Rust toolchain).
- BigQuery: `mode="merge"` not supported yet; not wired as a destination for the
  Google Sheets source.
- Google Sheets: source only, `mode="replace"` only (no usable cursor in a sheet).
- The GIL is released for the whole transfer, so other Python threads keep running.

## Troubleshooting

| symptom | cause / fix |
|---|---|
| `invalid input: source table … not found` | table name/schema wrong, or the URL points at the wrong database |
| `invalid input: mysql type '…' is not supported yet` | column type outside the map above — open an issue |
| `invalid input: parallel must be at least 1` | `parallel=0` was passed |
| transfer slower than the benchmarks | benchmarks run on localhost; across a network the wire is the wall. Also check the DB's own CPU — at high pipe counts the *database* is usually the bottleneck, not apitap |
| destination table lost after a crash | it was loaded with `durable=False`; re-run the load or `SET LOGGED` after loading |
| `NULL in non-nullable column` (ClickHouse route) | the range-split cursor column must be NOT NULL (it backs `ORDER BY`) |
