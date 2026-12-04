# iceberg:// destination — the optimization round (round I)

Status 2026-12-03: work order, written by the architect session. Base = main
6d0d477 (0.68.0). Nothing below is measured on 0.68.0 yet; the only iceberg
numbers on record are from v0.16.0 at 16 vCPU / 4 GB (`benchmarks/iceberg-showdown.md`:
full 10.3M 15.2 s / 773 MB, append +1M 2.2 s, merge 1M 3.8 s). There is no
number for the 0.5 vCPU / 256 MB cage, which is the tier the headline comes from.

Owner's ask: "optimize iceberg destination". Target, same as every route: as
fast as physics allows at 0.5 vCPU / 256 MB with flat memory, and proportionally
faster with more cores and memory. Answers must stay exact.

## 0. Team and rules

- Architect (main session) decides scope and every gate. Engineer codes, builds
  and measures. QA verifies independently. Engineer and QA do NOT message each
  other; every handoff goes through the architect.
- Builds, cargo check/test and every run happen on the VPS only
  (`ssh -i ~/.ssh/apitap_vps ubuntu@vps-f1d96aff.vps.ovh.ca`). Never on the MacBook.
- Engineer tree on the VPS: `~/apitap-ice` (rsync of the local repo, own
  `CARGO_TARGET_DIR=~/apitap-ice-target`). QA: `~/qa/ice/` only, own runner,
  own truth check, own build from source at least once. QA never edits source.
- rsync: ABSOLUTE source path, exclude `.git target dist benchmarks/wheels* benchmarks/.env`;
  `touch` synced sources before cargo; no local edits while a VPS→local rsync is pending.
- One VPS: timed runs and builds hold `~/w1/BENCH.lock` (flock). `df -h` before anything heavy.
- Every container gets `--memory` and `--cpus`, the truth readers too (DuckDB uncapped
  took the host down once). Data cap for iceberg tests: 10M rows.
- Timed runs: `APITAP_DEBUG` absent from the env (empty still enables it). Phase
  timings come from separate runs. n ≥ 3, report median and spread.
- Long jobs run detached; poll in calls ≤ 90 s; verify by artifact (log grows,
  container exists), never `pgrep` a name; never timeout-kill a run that holds
  a claim. After a wheel swap, check the installed `.so` md5 changed.
- A new test counts only after it was seen RED without the fix.
- The source database only scans and sends. Engine work lives in `apitap-core`,
  not the Python shim. User API stays one line.
- Each bench ends by dropping its destination tables and purging their objects;
  seeds stay. Rig containers created for this round are listed in the handback.
- No commit, no push, no publish. Reports go to `reports/ice-opt/` (local only).
- Production containers (`apitap_web`, `apitap_lab_*`, `apitap_caddy`, `apitap_registry`,
  `apitap_extract*`) are never touched.

## 1. What the code does today (read from the source, not measured)

- One pipe = one `ParquetEncoder` = one data file, streamed as S3 multipart parts
  of ≥ 8 MiB (`sink/iceberg.rs` `IcebergLoader`, `sink/s3.rs` `Multipart`).
  `send()` encodes, then awaits the part PUT in line: the encoder is idle while
  a part is on the wire.
- Writer properties: ZSTD(1) and nothing else (`wire/bqparquet.rs:555`) — crate
  defaults for dictionary, page size, statistics.
- Every part's payload goes through `content_sha256` (SigV4 signed payload).
- The manifest's `DataFile` carries path, size and record count. No column
  bounds, value counts or null counts: a reader cannot prune files from the
  manifest and must open footers.
- `append` carries existing manifests over and adds one: manifests grow by one
  per commit, never merged. Each commit GETs and rewrites the manifest list.
- A run calls `ensure_namespace` and `load_table` in `dest_state` and again in
  `prepare`, plus the guard's announce + peer listing, before a byte moves.
- `merge` = equality-delete file of the delta's keys + data files, one snapshot.
  Selection is `>=` on the cursor by design (never skip a tie).
- Open report (`reports/issue-draft-iceberg-merge-watermark-2026-12-03.md`, found on
  a local moto rig): an idle merge re-sends the boundary rows on every run, and
  the table shows `properties: {}` although the code sets the watermark
  properties in the commit. Unverified on MinIO + rest-fixture.

## 2. Phase A — measure everything first (no engine change)

Rig: MinIO + `apache/iceberg-rest-fixture` (recreate if gone; the gate's iceberg
legs show what it expects), source `apitap-bench-pg-src` `bench_data_10m_cap`
(15 cols) and a MySQL seed of the same shape if one exists (≤ 10M).
Wheel: 0.68.0 from PyPI (the shipped PGO wheel) as the baseline of record.

A1. The matrix. Tiers 0.5c/256MB, 2c/1GB, 8c/4GB. For each: wall, peak RSS,
user and system CPU seconds, pipes chosen, files written, bytes written, row
groups per file.
  - pg → ice: replace 10M · append +1M · merge 1M (500k updates + 500k inserts)
    · idle append · idle merge · append of 1,000 rows.
  - my → ice: replace (largest seed ≤ 10M).
  - log_based pg → ice: bootstrap + a steady stream of changes (one case, cage tier).
A2. The three floors at the cage tier, same bytes: (a) source drain only
  (COPY BINARY to nowhere), (b) drain + parquet encode with the output thrown
  away, (c) PUT of the finished files' bytes to MinIO by a minimal client.
  The wall is whichever floor the full run sits on.
A3. CPU profile (perf, `--symfs` for the container `.so`) of replace and merge at
  the cage tier: share in receive, decode, encode by column type, zstd, SHA-256,
  TLS/HTTP send, allocator.
A4. Fixed cost: for the idle and the 1,000-row runs, the list of HTTP requests
  (catalog and S3) with counts and time each. This is what a scheduled job pays every run.
A5. Growth: 300 consecutive 1,000-row appends into one table. Per commit: wall,
  manifest-list bytes, manifest count, metadata.json bytes. Then an idle run and
  a state-less bootstrap (`dest_data_max`) on that table.
A6. Reader side, capped containers: file sizes, row-group sizes, compressed
  bytes per column vs DuckDB's own writer on the same rows; time of a selective
  scan (`id` range, 0.1% of rows) and of a full count through DuckDB
  `iceberg_scan`; whether the manifest lets a reader skip files.
A7. Reproduce the idle-merge report on this rig: rows moved by three idle
  merges, and the table's properties after replace, append, merge.

Phase A handback: one table per item, raw logs under `reports/ice-opt/a/`, and
for every candidate in §3 the measured size of the prize (seconds, MB, requests)
or "no prize". No fixes in this phase.

## 3. Candidate levers (hypotheses; the architect picks after Phase A)

| id | lever | what would prove it |
|---|---|---|
| L1 | Encode while the previous part is on the wire (one part in flight per pipe, memory accounted in `parquet_residency`) | A2: full run well above max(floor b, floor c); A3: idle time in `send` |
| L2 | Payload hashing: skip or cheapen the SigV4 body hash where the store allows (`UNSIGNED-PAYLOAD` over TLS), never double-hash | A3: SHA-256 share |
| L3 | Writer properties A/B: dictionary page limit, data page size, statistics level, zstd level, per-type encoding | A6 bytes vs DuckDB; A3 encode share. Middle sizes are non-monotonic: measure, never guess |
| L4 | Request diet: one `load_table`/`ensure_namespace` per run, guard listing bounded | A4 |
| L5 | Column bounds + counts in the manifest `DataFile` (from the footer statistics the encoder already produces) | A6 selective scan opens every file |
| L6 | Manifest merge past a count threshold, so commit cost stops growing with history | A5 slope |
| L7 | Idle merge ends in zero rows without ever skipping a tie | A7 |
| L8 | Roll data files at a target size; keep row groups reader-friendly on big boxes | A6 file/row-group shape at 8c |
| L9 | Whatever stops the 2c and 8c tiers from scaling linearly | A1 scaling ratio |

Fixes must be general (every source, every mode) and must scale with cores and
memory, not be tuned to the cage. One build carries all chosen levers; then the
whole Phase A suite is rerun against the baseline.

## 4. Gates for the round

- Exact: row count and per-column checksum against the source for every mode,
  merge verified by raw file accounting (manifests + data files − delete files),
  since DuckDB and pyiceberg misread equality deletes at scale.
- Readable by DuckDB `iceberg_scan` and pyiceberg (where they support the layout)
  before and after; tables written by 0.68.0 are appended/merged by the new build.
- No regression on any other parquet lane (s3://, gs://, BigQuery parquet, to_parquet): the
  encoder is shared. Capped-tier RSS never above baseline + 5%.
- Full gate (`gate.py`, then `gate.py --matrix` after any leg registration) on the final md5, by QA.

## 5. Decisions log

2026-12-03, Phase A interim (engineer + QA, 0.68.0 wheel .so md5 af511c54…):

- Cage tier (0.5c/256MB) replace 10M: 188.9 s, 94 CPU-s → the half core is saturated; the wall is
  client CPU, not upload. **L1 dropped for the cage** (keep only if the 8c floors show upload wait).
- pg does not scale c2→c8 (55.9 → 38.1 s, 2.1 cores used); MySQL does (202 → 23.4 s). Floor (a) at
  P=8 pending (L9).
- **New lever L10 (source side, every destination):** a delta run (append/merge with a cursor) splits
  the heap into 12 ctid spans and filters on the cursor inside each — a full-heap TID scan every run;
  the cursor index is never used. append +1M: 19.3 s wall / 9.3 CPU-s; merge 1M: 32.1 s / 9.0 CPU-s;
  spans sum to 28–56 s of server time, and the few spans holding the delta starve the other pipes.
- L7 confirmed by both: every idle merge moves the boundary rows (1, or the tie count) and commits a
  snapshot with a data file + an equality-delete file; one such commit makes pyiceberg refuse the table.
  The issue draft's "properties {}" is not a defect: only replace and 0-row runs leave no watermark.
- L4: 14 requests on a stateful idle run (6 avoidable: 3× load table, 3× namespace, 2 multipart
  create+abort with 0 rows); 34 on a stateless one (16 footer GETs + 4 metadata GETs).
- L6: 300 commits → 300 manifests, commit 0.24 → 0.35 s, stateless bootstrap 4.5–5.2 s.
- L8: cage row groups are ~11.6k rows / 3.7 MB, 430 per file.
- QA defects outside the lever list: D1 numeric(38,s) at full precision refused ("malformed numeric
  overflow field", shared decoder); D2 decimals always FIXED_LEN_BYTE_ARRAY(16) (spec: int32/int64 for
  P ≤ 9 / ≤ 18); D4 failed first run or 0-row replace leaves an empty table in the catalog; D5 idle
  append after replace never stores a watermark, so it re-reads every footer each run.
- Pending before any lever is chosen: A2 floors, A3 profile, A6 reader side, A9 row-group A/B, CDC case.

## 6. Phase A verdict (2026-12-03) — where the time is

Numbers: `reports/ice-opt/a/phase-a-handback.md` (engineer) and `reports/ice-opt/qa/qa-phase-a.md` (QA).
Cage = 0.5 cpu / 256 MB, pg → ice, 10M rows × 15 cols, 2 pipes.

| what | wall | CPU-s |
|---|---|---|
| source only (psql COPY BINARY → /dev/null) | 27.4–29.6 s | ~13.5 |
| apitap read → Arrow, discarded | ~51.5 s | 18.7 |
| replace into a blackhole S3 | 180.4–184.4 s | 90–91 |
| replace into MinIO | 188.9 s | 94 |

The replace is CPU-bound in the parquet write path, and the profile says why: **malloc/free 41.7%,
memcpy 16.4%**, `push` 10.4%, parquet column writers 8.0%, zstd 7.3%, dictionary interner 3.5%, `Bytes`
refcount 3.3%, md5 1.4%, sha2 0.02%. `ColBuf::Bytes` is a `Vec<ByteArray>`: one heap allocation per
text/json/uuid cell (`f.to_vec()`), and `ColBuf::Dec` does the same per decimal (`to_be_bytes().to_vec()`);
uuid formatting allocates 16 strings per value. The Arrow read path decodes the same bytes for 18.7 CPU-s.

Bytes: 492 MB vs DuckDB zstd 210 MB for the same rows. Row-group size is not the cause (24 MiB groups:
474.6 MB, −5% CPU). Dictionary encoding on unique columns is: the dictionary never reaches the crate's
1 MB fallback inside an 11.6k–34.8k-row group, so ids/timestamps stay dictionary-encoded with
incompressible indices (two timestamp columns = 30% of the file).

Work-order §1 was wrong on two points: parts already go `UNSIGNED-PAYLOAD` + Content-MD5 (L2 ≈ 1.4%);
upload costs 4–8 s (L1 has no prize at the cage). At 8c the source floor is 15–21.7 s against a
30.6–51.5 s replace, so the 8c wall is ours too — judge L9 again after the CPU fix.

## 7. Phase B — the build (one build, every lever behind a test knob for A/B)

Order = priority. Each item names its RED-first test.

**E1. Allocation-free column buffers** (`wire/bqparquet.rs`; the prize: up to ~half the cage CPU).
- Text/json/bytes/uuid: one arena per column per row group (contiguous bytes + end offsets). At flush,
  freeze the arena once and hand the column writer `ByteArray`s that are slices of it (a refcount bump,
  no allocation, no copy), in bounded batches so the transient `Vec<ByteArray>` stays small. The arena's
  capacity is reused across row groups. uuid hex is written straight into the arena from a table.
- Decimals per the Iceberg/Parquet mapping: P ≤ 9 → INT32, P ≤ 18 → INT64, else FIXED_LEN_BYTE_ARRAY of
  the minimum length for P, values in one arena. `parquet_field`, the builder and dest_ice's delete-file
  schema must agree (one function decides). This also closes QA D2.
- `group_bytes` must count what is actually resident now (the 48-byte per-value overhead is gone); the
  unit test oracle `ColBuf::bytes()` follows. Then re-derive `parquet_residency` from a measured peak.
- Same treatment for the merge key companion and the CDC lane (`logbased/dest_ice.rs`) if they build
  per-value `ByteArray`s.
- Tests: byte-identical logical content vs 0.68.0 for every Delivered type (read both files back);
  decimal at each precision boundary (9/10, 18/19, 38) incl. negatives and NULLs.

**E2. Dictionary only where it pays** (`wire/bqparquet.rs`).
- Decide per column from the first row group's values (distinct ratio on a bounded sample; DuckDB's rule
  is dictionary when distinct ≤ rows/5), then build the file's `WriterProperties` with
  `set_column_dictionary_enabled` per column. A column that is not dictionary-encoded is PLAIN + zstd, or
  DELTA_BINARY_PACKED for int/timestamp if the A/B says so AND every reader in §4 plus BigQuery load
  accepts it. Footer min/max statistics must survive (the watermark bootstrap reads them).
- A/B to report before choosing: bytes and CPU for {dictionary always (today), adaptive+PLAIN,
  adaptive+DELTA} on bench_data_10m_cap and on a low-cardinality fixture (dictionary must still win there).

**E3. Row-group rung on equal pipes** (`pipeline/mod.rs::fit`). After E1's new residency numbers: on a
tie in pipes prefer the larger row group (thin chunk if that is what fits). Accept only if the cage peak
stays ≤ 205 MB over 10 runs with no OOM and wall does not regress; otherwise leave `fit` alone and say so.
The existing RED control at `pipeline/mod.rs:1305` documents the old choice — update it deliberately.

**F1. An idle merge ends in zero.** Keep `>=` (never skip a tie). The encoder tracks, for the rows at
the run's maximum cursor, (count, order-independent 128-bit hash of the raw tuples); the commit stores it
as `apitap.watermark-tie.<src>` next to the watermark. A merge whose whole delta sits at the stored
watermark with the same (count, hash) commits nothing: files swept, no snapshot, 0 rows reported.
Anything else (a new tie, a changed tie row, any row above) proceeds exactly as today. No stored tie
(older tables, first run) = today's behaviour once, then steady. Tests: 3 idle merges → 0 rows and no new
snapshot; a late tie row is picked up; a tie row changed in place is picked up; a table written by 0.68.0.

**F2. A bootstrapped watermark is stored even when nothing moves** (QA D5). An incremental run that
found no state, bootstrapped from footers and moved 0 rows commits a properties-only update (no
snapshot), so the next idle run is stateful.

**F3. Request diet.** One `ensure_namespace` and one `load_table` per run (carry the metadata from
`dest_state` to `prepare`; the commit's requirements already catch a stale read), and open a multipart
upload only when the first part or the tail is ready to send — a 0-row pipe opens nothing. Target: a
stateful idle run ≤ 8 requests (14 today). A file smaller than one part may use a single PUT if that
is simpler than create+part+complete.

**S1. A delta scans the delta** (`source/postgres.rs`). When the delta's cursor is not an integer but
leads a btree index, split by cursor value (min/max under the delta predicate, the int-cursor path
generalised to timestamp/date/numeric) instead of ctid page spans that scan the whole heap. Keep ctid
spans when there is no index. Ship only if merge 1M at the cage and at 8c improves; the source still only
scans and sends. Report the MySQL equivalent's behaviour (measure my → ice append/merge 1M first).

**D1.** `numeric(38,s)` at full precision decodes (shared decoder `wire/pgcopy.rs`); RED = QA's
`qa_ice_num38`. **D4.** A run that created the table and failed before any snapshot removes it.

Deferred, with the evidence: L1 (≤ 8 s of 189), L2 (already unsigned; drop the 8 MiB `body.clone()` per
send only if it is a two-line change), L5 manifest bounds (selective scans already 25–50 ms through
footer statistics at this file count), L6 manifest merge (+0.4 ms per commit; F1/F2 remove the idle
commits and most stateless bootstraps that made it matter), L8 file rolling.

### Targets (cage, pg → ice, same `ice_src`, n ≥ 3, QA-verified exact)

| cell | 0.68.0 | accept | aim ("sisa setengah") |
|---|---|---|---|
| replace 10M wall | 188.9 s | ≤ 130 s | ≤ 95 s |
| replace 10M CPU-s | 94 | ≤ 65 | ≤ 47 |
| bytes written | 494 MB | ≤ 350 MB | ≤ 250 MB |
| append +1M | 21.9 s | ≤ 14 s | ≤ 11 s |
| merge 1M | 31–34 s | ≤ 20 s | ≤ 16 s |
| idle merge | 1–3 rows + snapshot | 0 rows, no snapshot | same |
| stateful idle run | 14 requests | ≤ 8 | same |
| peak RSS | 154 MB | ≤ 205 MB | ≤ 162 MB |

my → ice replace (202 s) and the 2c/8c tiers are rerun with the same suite; 8c must scale at least as
well as before. Every other parquet lane (s3://, gs://, BigQuery parquet, to_parquet, log_based → ice)
is rerun for exactness and no regression.

## 8. Owner's bar, restated 2026-12-03: fastest at 0.5 core / 256 MB

"Ingat jadi tercepat di 256 MB RAM dan 0.5 core." The cage tier is the tier that decides every trade in
this round; 2c/8c are scaling checks, never the reason for a choice.

- A lever that helps a big tier and costs the cage is rejected. E3 (larger row groups) is judged on the
  cage only: it ships only if cage wall and CPU do not get worse and the peak stays ≤ 205 MB.
- "Fastest" is a claim against rivals, so the round ends with a **cage showdown** for pg → Iceberg on
  the same rig and rows (replace 10M, append +1M, merge 1M; 0.5 cpu / 256 MB; exact answers):
  apitap candidate vs 0.68.0 vs each rival that can write Iceberg through a REST catalog —
  DuckDB (postgres scanner → iceberg), pyiceberg + connectorx/ADBC, dlt (iceberg table format),
  ingestr if it has gained an Iceberg destination. Rules: `benchmark-fairness-rules` in full — each
  rival's best configuration and a streaming/batched variant so it does not simply OOM if a bounded
  path exists; n ≥ 3 interleaved; wall and CPU reported once; our pipe count disclosed; the floors of §6
  quoted; a rival that cannot finish in 256 MB is also measured at the smallest memory where it does.
- The floor to beat is physics, not a rival: source drain 28 s and read → Arrow 51.5 s at the cage.
  Report the candidate as "floor + x%".
- QA runs the showdown (independent of the engineer); the architect audits it against the fairness
  checklist before any number is quoted outside the repo.

## 9. Rulings on QA's Phase B prep review (2026-12-03)

QA's RED/GREEN table on 0.68.0: `reports/ice-opt/qa/qa-phase-b-prep.md`. Accepted, and §7 changes:

1. **S1 covers timestamp/date cursors only.** Numeric cursors are refused today ("not usable for
   append/merge"); splitting by numeric value would be a feature, out of this round.
2. **S1 spans are open at both ends**, like the int-cursor path: the first span's lower bound is the
   watermark predicate itself, the last has no upper bound, NULL cursors ride the last span. A row
   committed between the probe and the workers' snapshot must be read whatever its cursor value.
   S1's premise is narrowed: with an index a small/idle delta is already fast (0.2 s); the prize is the
   large delta whose ctid spans are unbalanced. Ship only on a measured cage win for merge 1M.
3. **One memory gate (replaces §4's "+5%")**: on every capped route (iceberg, s3://, gs://, BigQuery
   parquet, to_parquet, log_based → ice) the 0.5 cpu / 256 MB peak stays ≤ 205 MB and there is no OOM
   in 10 consecutive runs. A route whose peak rises by more than 5% over its 0.68.0 baseline is listed
   with the reason.
4. **E3 touches `pipeline::fit`, which every route uses**: its gate is ruling 3 on all capped routes,
   not on iceberg alone.
5. **The spec decimal layout (INT32/INT64/minimum FIXED) is for Iceberg only.** s3://, gs://,
   BigQuery parquet and to_parquet keep FIXED_LEN_BYTE_ARRAY(16) — an existing dataset of plain parquet
   files must not get mixed physical types for one column — but lose the per-value allocation the same
   way. The encoder takes the layout as a parameter; one function still decides it for the field
   schema, the builder and the delete-file schema. Iceberg tables holding 0.68.0 files and new files
   are tested (footer bootstrap incl. MySQL BIGINT UNSIGNED = decimal(20,0): FIXED(16) next to FIXED(9)).
6. **D4's drop is conditional**: same table uuid as the one this run created, zero snapshots, no purge
   request; anything else is left alone.
7. **F2's properties-only commit carries the same requirements as a data commit** (uuid match and
   ref-snapshot-id match), so it cannot overwrite a concurrent writer's state.
8. **New D7 (QA, RED on 0.68.0): a refused (400) or conflicted-then-landed (409) commit leaves the losing
   attempt's manifest and manifest-list objects orphaned.** In scope: each attempt's metadata objects are
   deleted when that attempt is known not to be the landed one; never on an Unknown outcome.
9. **E2 covers text columns too** (QA: text is 2.5–4× DuckDB's size; DuckDB at our own row-group size and
   zstd level 1 still writes 18.5 MB vs our 44.6 MB per 1M rows — the gap is encoding choice alone).

## 10. Encoding default (2026-12-03, after QA's reader matrix — `reports/ice-opt/qa/reader-matrix.md`)

Cage, replace 10M, cand1 (.so 811a4027…), engineer n=2: always-dictionary 85.6/86.0 s, 497 MB ·
adaptive + PLAIN 72.5/73.8 s, 311 MB · adaptive + DELTA_BINARY_PACKED 64.0 s, 131 MB.

QA: Spark with Iceberg 1.4.3 / 1.8.1 / 1.9.2 and default vectorized reads REFUSES every DELTA table
("Cannot support vectorized reads for column … with encoding DELTA_BINARY_PACKED"); 1.10.1 and 1.12.0
read it; managed platforms are largely still on 1.6–1.9. PLAIN + adaptive dictionary and the spec
decimal layout are exact on Spark 1.4.3–1.12.0 (vectorized on and off), Trino 484, DuckDB 2.0.1,
pyarrow, pyiceberg, BigQuery load, including tables mixing 0.68.0 files with new ones.

**Ruling: the default is adaptive dictionary + PLAIN on every lane.** A table that the mainstream
reader cannot open is a broken table, whatever it saved. DELTA_BINARY_PACKED is an explicit opt-in on
the Iceberg lane only, documented with the reader requirement (Spark needs Iceberg ≥ 1.10 or
vectorization off). Headline numbers quote the default; the opt-in is quoted as the opt-in.
The remaining gap on the default (311 MB, ~73 s) is attacked through row-group size (§7 E3 /
decoupling), zstd and page parameters — measured at the cage, not through a riskier encoding.

## 11. Rulings after the candidate-6 A/Bs (2026-12-03)

Engineer's bench, n=2 per cell, 10M rows × 15 columns; QA has not reproduced these.

| question | evidence | ruling |
|---|---|---|
| no-delta replace: `id` ranges or ctid pages | 2 pipes 54.0 → 27.8 s, 4 pipes 24.9 → 16.5 s (uncapped-quota tier); written bytes 316–357 → 119 MB; same on the pristine seed table | ctid pages, PG ≥ 14. Guard leg seen RED on two mutants. |
| read lane spans | cage: ctid 46 s, one stream 50–54 s, `id` ranges 108–117 s | ctid pages become the default, same snapshot guard; own RED by mutation for overlapping bounds; the missing-shared-snapshot mutant stays GREEN on the read lane (known test gap, guarded by the transfer lane on the same code) |
| dictionary rule | once-per-file is the smallest on three data shapes (119 / 104 / 2.8 MB at one pipe) and no slower; fallback 64 KiB / 256 KiB / 1 MiB is 10–60% larger | keep once-per-file; fallback removed; per-row-group decision not this round |
| pipes at ≤ 1 cpu | cage: 2 pipes 48.8 s / 125 MB, 1 pipe 50.9 s / 119 MB | planner unchanged |
| splitting a single pipe | 53.3 vs 53.8 s | rejected |
| delta spans by cursor value (S1) | cage, n=3, 48 cells exact: 2 pipes append 9.1 → 8.2 s, merge 24.3 [11.3–27.3] → 9.4 [8.3–10.4] s at equal CPU; 1 pipe a tie | adopted as the default for timestamp/date cursors |
| parquet 58, chunk-level statistics, larger row-group rung | — | not this round |

The earlier 3× swing in written bytes came from the `id`-range spans feeding rows in a different
order to the first row group, not from the dictionary rule itself.

## 12. Final candidate (2026-12-04): cand8

cand8 = cand7 + the read-lane consumer reserve. `.so` md5 `1ae7302e…`, plain `--release` from the
tree this document ships with. Cage 0.5 cpu / 256 MB, 10M × 15, n=3, truth exact: replace
**48.3–49.7 s / 128 MB written** vs 0.68.0 188.7–196.5 s / 446–498 MB; append 1M 8.0–8.3 vs
19.7–20.7 s; merge 1M 8.8–10.3 vs 22.3–34.8 s; idle 0 rows; s3:// 51.6–53.6 vs 185.7–189.0 s;
to_parquet 39.9–40.5 s / 176–185 MB vs 70.9–73.5 s / 227–231 MB; MySQL → ice 67–73 vs 198–203 s.
Memory gate 10 runs: iceberg 137, s3 139, to_parquet 190 MB (gate 205), no OOM.

What is in the release, beyond §10–§11: ctid page spans for no-delta Postgres transfers **and**
reads (int ranges stay for a delta, PG < 14 and a partitioned parent), the consumer reserve in
`fit`/the explicit clamp/the shared claim (`_to_parquet_reserve`, pyo3 kwarg, new leg
`e2e_to_parquet_memory.py`), and `Reader.parallel` (the pipes actually opened).

Documented residuals, accepted for this round:

- **D4's empty-table drop is check-then-DELETE.** The claim excludes other apitap runs, not a
  Spark/Trino writer that commits between the uuid/snapshot check and the `DELETE`; that writer can
  lose a zero-snapshot table it did not own. Narrow (the table was created by this run and has no
  snapshot), not fixable with the REST API's unconditional delete; keep in view if a foreign writer
  shares catalogs with apitap.
- **F3's cached destination metadata** widens the window in which a drop-and-recreate is caught only
  by the uuid/schema-id requirements, not by the read; the conflict retry re-commits the already
  written files.
- **S1 cut points round-trip through the cursor type's text form**, so the probe and the span
  sessions must share `DateStyle`/`TimeZone` (same role and URL today; a role-level setting is the
  edge).
- **A 0-row replace into a new table** sweeps and returns without a commit (pre-existing; the hunk
  now also seeds the watermark there).
- **The consumer reserve is claimed per open read**, not per process: two concurrent `to_parquet`
  readers each reserve the writer's share at 256 MB, so the second gets one pipe (conservative; a
  writer exists for each read handle's lifetime, not for the claim's).
- **A dictionary decision is taken once per encoder from its first row group**; a first file that
  closes with 0 rows would lock later files to PLAIN (no reachable path today: every loader stops
  after a 0-row file).
- `Reader.columns` no longer starts the engine (it probes the schema) so `to_parquet()` can declare
  its reserve; `read(query=…)` and an explicit `columns=` still start it and keep the old order.
