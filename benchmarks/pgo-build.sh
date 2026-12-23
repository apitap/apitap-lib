#!/usr/bin/env bash
# PGO wheel build — the recipe measured at −12% wall on the CPU-bound tier
# (0.5 vCPU / 256 MB, mysql→clickhouse 10M: 44.8s → 39.5s) and neutral at 16c
# where the databases are the wall. Release wheels should ship PGO-built.
#
# Three phases, all inside the maturin manylinux container so the LLVM that
# instruments is the LLVM that merges:
#   1. instrumented build (-Cprofile-generate)
#   2. TRAINING: run every route the wheel supports — profiles are per-branch,
#      and routes missing from training can REGRESS (pydantic-core measured
#      -14% on untrained paths). Uses the bench containers from run-server.sh
#      at 1M rows per route.
#   3. merge + optimized rebuild (-Cprofile-use)
#
# Usage: benchmarks/pgo-build.sh   (from the repo root, bench containers up)
set -euo pipefail
cd "$(dirname "$0")/.."
REPO="$PWD"

PS='postgresql://postgres:bench@127.0.0.1:5544/apitap_bench_src'
PD='postgresql://postgres:bench@127.0.0.1:5545/apitap_bench_dst'
CH='clickhouse://default:bench@127.0.0.1:8124/default'
MY='mysql://root:bench@127.0.0.1:3307/bench'
MYD='mysql://root:bench@127.0.0.1:3308/bench'   # second MySQL for the MySQL->MySQL sink path

rm -rf pgo-data merged.profdata && mkdir -p pgo-data benchmarks/wheels && chmod 777 pgo-data benchmarks/wheels

echo "== 1/3 instrumented build =="
rm -f benchmarks/wheels/*.whl 2>/dev/null || true
docker run --rm --cpus=4 --memory=6g -v "$REPO":/io -v apitap-bench-cargo:/root/.cargo/registry \
    -e RUSTFLAGS="-Cprofile-generate=/pgodata" \
    ghcr.io/pyo3/maturin build --release -m py-apitap/Cargo.toml -o benchmarks/wheels
printf 'FROM python:3.12-slim\nCOPY *.whl /tmp/\nRUN pip install --no-cache-dir /tmp/*.whl pyarrow duckdb==1.5.5 polars\n' \
    | docker build -q -t apitap-pgo:inst -f- benchmarks/wheels

echo "== 2/3 training (all routes, 1M) =="
train() {
    docker run --rm --network=host --cpus=4 --memory=2g \
        -v "$REPO/pgo-data":/pgodata -e LLVM_PROFILE_FILE=/pgodata/apitap-%m-%p.profraw \
        apitap-pgo:inst python -c "
import apitap
apitap.transfer('$1', '$2', table='$3')"
}
# Object-store lanes (0.16.0): the parquet encoder + SigV4 client + Iceberg
# commit path are distinct hot branches — untrained they can regress.
S3T="s3://apitap-bench/pgotrain?format=parquet&endpoint=http://127.0.0.1:9100&access_key_id=bench&secret_access_key=benchbench"
ICET="iceberg://127.0.0.1:8181/pgotrain?endpoint=http://127.0.0.1:9100&access_key_id=bench&secret_access_key=benchbench"
# Clear any stale pgotrain Iceberg catalog entries before training.
curl -s -X POST -H 'Content-Type: application/json' -d '{"namespace":["pgotrain"]}' http://127.0.0.1:8181/v1/namespaces >/dev/null 2>&1 || true
for tbl in bench_data_1m bench_my_1m pgo_my_ice_wide; do
    curl -s -X DELETE "http://127.0.0.1:8181/v1/namespaces/pgotrain/tables/${tbl}?purgeRequested=true" >/dev/null 2>&1 || true
done
for _ in 1 2; do
    train "$PS" "$PD" public.bench_data_1m
    train "$PS" "$CH" public.bench_data_1m
    train "$MY" "$CH" bench_my_1m
    train "$MY?ssl-mode=disabled" "$CH" bench_my_1m
    train "$MY" "$PD" bench_my_1m
    train "$MY" "$MYD" bench_my_1m
    train "$PS" "$MYD" public.bench_data_1m   # pg->mysql (0.13.0): pgmytsv transcoder
    train "$PS" "$S3T" public.bench_data_1m   # s3 multipart + parquet encode
    train "$PS" "$ICET" public.bench_data_1m  # iceberg: same lane + REST commit
    train "$MY" "$ICET" bench_my_1m            # mysql->iceberg (TLS): MyParquetFramer
    train "$MY?ssl-mode=disabled" "$ICET" bench_my_1m  # mysql->iceberg (plaintext): MyParquetFramer
done
# 0.69.11: train 0.5 vCPU / 256 MB Mib8 direct wire-to-Parquet Iceberg full-load hot loops.
for pair in "$PS|public.bench_data_1m" "$MY?ssl-mode=disabled|bench_my_1m" "$MY|bench_my_1m"; do
    src_u="${pair%%|*}"; tbl="${pair##*|}"
    docker run --rm --network=host --cpus=0.5 --memory=256m --memory-swap=256m \
        -v "$REPO/pgo-data":/pgodata -e LLVM_PROFILE_FILE=/pgodata/apitap-%m-%p.profraw \
        apitap-pgo:inst python -c "
import apitap
apitap.transfer('$src_u', '$ICET', table='$tbl')"
done
# log_based CDC (0.17.0): pgoutput decode + collapse + walsender are new hot
# branches. Bootstrap + one drained window against the logical-wal source.
docker exec apitap-bench-pg-src psql -U postgres -d apitap_bench_src -Atc \
    "DROP TABLE IF EXISTS pgo_cdc; CREATE TABLE pgo_cdc(id int primary key, v text); \
     INSERT INTO pgo_cdc SELECT g, 'v'||g FROM generate_series(1,200000) g" >/dev/null
docker run --rm --network=host --cpus=4 --memory=2g \
    -v "$REPO/pgo-data":/pgodata -e LLVM_PROFILE_FILE=/pgodata/apitap-%m-%p.profraw \
    apitap-pgo:inst python -c "
import apitap
apitap.transfer('$PS', '$PD', table='pgo_cdc', mode='log_based')"
docker exec apitap-bench-pg-src psql -U postgres -d apitap_bench_src -Atc \
    "INSERT INTO pgo_cdc SELECT g, 'w'||g FROM generate_series(200001,400000) g; \
     UPDATE pgo_cdc SET v='u' WHERE id <= 50000; DELETE FROM pgo_cdc WHERE id BETWEEN 60000 AND 70000" >/dev/null
docker run --rm --network=host --cpus=4 --memory=2g \
    -v "$REPO/pgo-data":/pgodata -e LLVM_PROFILE_FILE=/pgodata/apitap-%m-%p.profraw \
    apitap-pgo:inst python -c "
import apitap
apitap.transfer('$PS', '$PD', table='pgo_cdc', mode='log_based')"
docker exec apitap-bench-pg-src psql -U postgres -d apitap_bench_src -Atc \
    "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name LIKE 'apitap_%'; \
     DROP TABLE pgo_cdc" >/dev/null 2>&1 || true
docker exec apitap-bench-pg-dst psql -U postgres -d apitap_bench_dst -Atc \
    "DROP TABLE IF EXISTS pgo_cdc; DELETE FROM _apitap_state WHERE dest_table='pgo_cdc'" >/dev/null 2>&1 || true

# T10 (0.57.0): the same drain into CLICKHOUSE. dest_ch's `input()` INSERT path
# and its owned Statements are new and hot, and profiles are per-branch — an
# untrained route regresses (the same class as the BigQuery lanes below).
docker exec apitap-bench-pg-src psql -U postgres -d apitap_bench_src -Atc \
    "DROP TABLE IF EXISTS pgo_cdc_ch; CREATE TABLE pgo_cdc_ch(id int primary key, v text); \
     INSERT INTO pgo_cdc_ch SELECT g, 'v'||g FROM generate_series(1,200000) g" >/dev/null
docker run --rm --network=host --cpus=4 --memory=2g \
    -v "$REPO/pgo-data":/pgodata -e LLVM_PROFILE_FILE=/pgodata/apitap-%m-%p.profraw \
    apitap-pgo:inst python -c "
import apitap
apitap.transfer('$PS', '$CH', table='pgo_cdc_ch', mode='log_based')"
docker exec apitap-bench-pg-src psql -U postgres -d apitap_bench_src -Atc \
    "INSERT INTO pgo_cdc_ch SELECT g, 'w'||g FROM generate_series(200001,400000) g; \
     UPDATE pgo_cdc_ch SET v='u' WHERE id <= 50000; DELETE FROM pgo_cdc_ch WHERE id BETWEEN 60000 AND 70000" >/dev/null
docker run --rm --network=host --cpus=4 --memory=2g \
    -v "$REPO/pgo-data":/pgodata -e LLVM_PROFILE_FILE=/pgodata/apitap-%m-%p.profraw \
    apitap-pgo:inst python -c "
import apitap
apitap.transfer('$PS', '$CH', table='pgo_cdc_ch', mode='log_based')"
docker exec apitap-bench-pg-src psql -U postgres -d apitap_bench_src -Atc \
    "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name LIKE 'apitap_%'; \
     DROP TABLE pgo_cdc_ch" >/dev/null 2>&1 || true
docker exec apitap-bench-ch clickhouse-client -q \
    "DROP TABLE IF EXISTS default.pgo_cdc_ch SYNC; \
     ALTER TABLE default._apitap_state DELETE WHERE dest_table = 'pgo_cdc_ch' SETTINGS mutations_sync = 2" \
    >/dev/null 2>&1 || true

# 0.69.3: train PG 15+ pgsnap (4-way MVCC COPY BINARY delta + PK anti-diff) into ClickHouse.
docker exec apitap-bench-pg-src psql -U postgres -d apitap_bench_src -Atc \
    "DROP TABLE IF EXISTS pgo_cdc_ch_wide; \
     CREATE TABLE pgo_cdc_ch_wide AS SELECT * FROM public.bench_data_1m WHERE id <= 100000; \
     ALTER TABLE pgo_cdc_ch_wide ADD PRIMARY KEY (id)" >/dev/null
docker run --rm --network=host --cpus=4 --memory=2g \
    -v "$REPO/pgo-data":/pgodata -e LLVM_PROFILE_FILE=/pgodata/apitap-%m-%p.profraw \
    apitap-pgo:inst python -c "
import apitap
apitap.transfer('$PS', '$CH', table='pgo_cdc_ch_wide', mode='log_based')"
docker exec apitap-bench-pg-src psql -U postgres -d apitap_bench_src -Atc \
    "UPDATE pgo_cdc_ch_wide SET regular_int = regular_int + 1, big_int = big_int + 10 WHERE id <= 60000; \
     UPDATE pgo_cdc_ch_wide SET regular_int = regular_int + 1, big_int = big_int + 10 WHERE id <= 60000; \
     DELETE FROM pgo_cdc_ch_wide WHERE id > 95000" >/dev/null
docker run --rm --network=host --cpus=4 --memory=2g \
    -v "$REPO/pgo-data":/pgodata -e LLVM_PROFILE_FILE=/pgodata/apitap-%m-%p.profraw \
    apitap-pgo:inst python -c "
import apitap
apitap.transfer('$PS', '$CH', table='pgo_cdc_ch_wide', mode='log_based')"
docker exec apitap-bench-pg-src psql -U postgres -d apitap_bench_src -Atc \
    "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name LIKE 'apitap_%'; \
     DO \$\$ DECLARE r record; BEGIN FOR r IN SELECT pubname FROM pg_publication WHERE pubname LIKE 'apitap_%_s_' OR pubname IN (SELECT pubname FROM pg_publication_tables WHERE tablename IN ('pgo_cdc','pgo_cdc_ch','pgo_cdc_ch_wide')) LOOP EXECUTE format('DROP PUBLICATION IF EXISTS %I', r.pubname); END LOOP; END \$\$; \
     DROP TABLE IF EXISTS pgo_cdc_ch_wide" >/dev/null 2>&1 || true
docker exec apitap-bench-ch clickhouse-client -q \
    "DROP TABLE IF EXISTS default.pgo_cdc_ch_wide SYNC; \
     ALTER TABLE default._apitap_state DELETE WHERE dest_table = 'pgo_cdc_ch_wide' SETTINGS mutations_sync = 2" \
    >/dev/null 2>&1 || true

# GCS (both formats) needs live GCP creds: set GCS_TRAIN_URL to the parquet
# URL (gcs://bucket/prefix?format=parquet&credentials=/abs/key.json) and
# GCS_TRAIN_SA to the key path; skipped otherwise.
if [ -n "${GCS_TRAIN_URL:-}" ] && [ -n "${GCS_TRAIN_SA:-}" ]; then
    train_gcs() {
        docker run --rm --network=host --cpus=4 --memory=2g \
            -v "$REPO/pgo-data":/pgodata -e LLVM_PROFILE_FILE=/pgodata/apitap-%m-%p.profraw \
            -v "$GCS_TRAIN_SA":/sa/key.json:ro \
            apitap-pgo:inst python -c "
import apitap
apitap.transfer('$PS', '$1', table='public.bench_data_1m', dest_table='pgo_train_gcs')"
    }
    train_gcs "$GCS_TRAIN_URL"
    train_gcs "${GCS_TRAIN_URL/format=parquet/format=csv}"
fi
# BigQuery route (both lanes — untrained branches can regress): needs a live
# project. Set BQ_TRAIN_URL='bigquery://proj/ds?credentials=/sa/key.json' and
# BQ_TRAIN_SA=/abs/path/key.json to enable; skipped otherwise.
if [ -n "${BQ_TRAIN_URL:-}" ] && [ -n "${BQ_TRAIN_SA:-}" ]; then
    for par in 8 2; do  # 8 = parquet lane, 2 = CSV lane
        docker run --rm --network=host --cpus=4 --memory=2g \
            -v "$REPO/pgo-data":/pgodata -e LLVM_PROFILE_FILE=/pgodata/apitap-%m-%p.profraw \
            -v "$BQ_TRAIN_SA":/sa/key.json:ro \
            apitap-pgo:inst python -c "
import apitap
apitap.transfer('$PS', '$BQ_TRAIN_URL', table='public.bench_data_1m',
                dest_table='pgo_train_bq', parallel=$par)"
    done
fi

# read() -> Arrow (0.21.0): the arrowcol builders, raw COPY plane and the
# capsule stream are new hot branches — train BOTH consumption shapes
# (streaming pull and the materialize fast path).
docker run --rm --network=host --cpus=4 --memory=2g \
    -v "$REPO/pgo-data":/pgodata -e LLVM_PROFILE_FILE=/pgodata/apitap-%m-%p.profraw \
    apitap-pgo:inst python -c "
import apitap, pyarrow as pa
rdr = pa.RecordBatchReader.from_stream(apitap.read('$PS', table='public.bench_data_1m'))
assert sum(b.num_rows for b in rdr) == 1_000_000"
docker run --rm --network=host --cpus=4 --memory=2g \
    -v "$REPO/pgo-data":/pgodata -e LLVM_PROFILE_FILE=/pgodata/apitap-%m-%p.profraw \
    apitap-pgo:inst python -c "
import apitap
assert apitap.read('$PS', table='public.bench_data_1m').to_arrow().num_rows == 1_000_000"
# 0.22.0: the projection-pushdown path (columns= narrows the SELECT and the
# decode) is its own hot shape — train it too.
docker run --rm --network=host --cpus=4 --memory=2g \
    -v "$REPO/pgo-data":/pgodata -e LLVM_PROFILE_FILE=/pgodata/apitap-%m-%p.profraw \
    apitap-pgo:inst python -c "
import apitap, pyarrow as pa
rdr = pa.RecordBatchReader.from_stream(
    apitap.read('$PS', table='public.bench_data_1m', columns=['big_int', 'regular_int']))
assert sum(b.num_rows for b in rdr) == 1_000_000"
# 0.24.0: the mysql read lanes — the RAW wire plane (mywire packet walk +
# append_cell) and the sqlx direct-Arrow fallback are both hot shapes.
docker run --rm --network=host --cpus=4 --memory=2g \
    -v "$REPO/pgo-data":/pgodata -e LLVM_PROFILE_FILE=/pgodata/apitap-%m-%p.profraw \
    apitap-pgo:inst python -c "
import apitap, pyarrow as pa
rdr = pa.RecordBatchReader.from_stream(apitap.read('$MY', table='bench_my_1m'))
assert sum(b.num_rows for b in rdr) == 1_000_000"
docker run --rm --network=host --cpus=4 --memory=2g \
    -v "$REPO/pgo-data":/pgodata -e LLVM_PROFILE_FILE=/pgodata/apitap-%m-%p.profraw \
    -e APITAP_MY_RAW=0 apitap-pgo:inst python -c "
import apitap, pyarrow as pa
rdr = pa.RecordBatchReader.from_stream(
    apitap.read('$MY', table='bench_my_1m', columns=['big_int', 'regular_int']))
assert sum(b.num_rows for b in rdr) == 1_000_000"

# 0.25.0: the mysql binlog CDC lanes (mywire dump, mybinlog decode,
# collapse+apply) — one small bootstrap+mutate+drain cycle trains them.
docker run --rm --network=host --cpus=4 --memory=2g \
    -v "$REPO/pgo-data":/pgodata -e LLVM_PROFILE_FILE=/pgodata/apitap-%m-%p.profraw \
    apitap-pgo:inst python -c "
import subprocess, apitap
m = lambda q: subprocess.run(['mysql','-h','127.0.0.1','-P','3307','-uroot','-pbench','-N','-e',q], check=True)
" 2>/dev/null || true
docker exec apitap-bench-my mysql -uroot -pbench -N -e "DROP TABLE IF EXISTS bench.pgo_cdc; CREATE TABLE bench.pgo_cdc (id INT PRIMARY KEY, v VARCHAR(40), d DECIMAL(10,2)); INSERT INTO bench.pgo_cdc SELECT id, small_str, decimal_val FROM bench.bench_my_1m LIMIT 50000;"
docker exec apitap-bench-pg-dst psql -U postgres -d apitap_bench_dst -Atc "DROP TABLE IF EXISTS pgo_cdc; DO \$\$ BEGIN IF to_regclass('_apitap_state') IS NOT NULL THEN DELETE FROM _apitap_state WHERE dest_table='pgo_cdc'; END IF; END \$\$;" >/dev/null
docker run --rm --network=host --cpus=4 --memory=2g \
    -v "$REPO/pgo-data":/pgodata -e LLVM_PROFILE_FILE=/pgodata/apitap-%m-%p.profraw \
    apitap-pgo:inst python -c "
import apitap
apitap.transfer('$MY', 'postgresql://postgres:bench@127.0.0.1:5545/apitap_bench_dst', table='pgo_cdc', mode='log_based')"
docker exec apitap-bench-my mysql -uroot -pbench -N -e "UPDATE bench.pgo_cdc SET d = d + 1 WHERE id <= 20000; DELETE FROM bench.pgo_cdc WHERE id > 45000;"
docker run --rm --network=host --cpus=4 --memory=2g \
    -v "$REPO/pgo-data":/pgodata -e LLVM_PROFILE_FILE=/pgodata/apitap-%m-%p.profraw \
    apitap-pgo:inst python -c "
import apitap
apitap.transfer('$MY', 'postgresql://postgres:bench@127.0.0.1:5545/apitap_bench_dst', table='pgo_cdc', mode='log_based')"
docker exec apitap-bench-pg-dst psql -U postgres -d apitap_bench_dst -Atc "DROP TABLE IF EXISTS pgo_cdc; DELETE FROM _apitap_state WHERE dest_table='pgo_cdc';" >/dev/null
# MySQL -> ClickHouse log_based CDC (mybinlog arena decode + direct RowBinary
# renderer + ChConn::insert_bytes_*).
docker exec apitap-bench-my mysql -uroot -pbench -N -e "DROP TABLE IF EXISTS bench.pgo_cdc_ch; CREATE TABLE bench.pgo_cdc_ch (id INT PRIMARY KEY, v VARCHAR(40), d DECIMAL(10,2)); INSERT INTO bench.pgo_cdc_ch SELECT id, small_str, decimal_val FROM bench.bench_my_1m LIMIT 50000;"
docker exec apitap-bench-ch clickhouse-client -q "DROP TABLE IF EXISTS default.pgo_cdc_ch SYNC; ALTER TABLE default._apitap_state DELETE WHERE dest_table = 'pgo_cdc_ch' SETTINGS mutations_sync = 2" >/dev/null 2>&1 || true
docker run --rm --network=host --cpus=4 --memory=2g \
    -v "$REPO/pgo-data":/pgodata -e LLVM_PROFILE_FILE=/pgodata/apitap-%m-%p.profraw \
    apitap-pgo:inst python -c "
import apitap
apitap.transfer('$MY?ssl-mode=disabled', '$CH', table='pgo_cdc_ch', mode='log_based')"
docker exec apitap-bench-my mysql -uroot -pbench -N -e "UPDATE bench.pgo_cdc_ch SET d = d + 1 WHERE id <= 20000; DELETE FROM bench.pgo_cdc_ch WHERE id > 45000;"
docker run --rm --network=host --cpus=4 --memory=2g \
    -v "$REPO/pgo-data":/pgodata -e LLVM_PROFILE_FILE=/pgodata/apitap-%m-%p.profraw \
    apitap-pgo:inst python -c "
import apitap
apitap.transfer('$MY?ssl-mode=disabled', '$CH', table='pgo_cdc_ch', mode='log_based')"
docker exec apitap-bench-my mysql -uroot -pbench -N -e "DROP TABLE IF EXISTS bench.pgo_cdc_ch;" >/dev/null 2>&1 || true
docker exec apitap-bench-ch clickhouse-client -q "DROP TABLE IF EXISTS default.pgo_cdc_ch SYNC; ALTER TABLE default._apitap_state DELETE WHERE dest_table = 'pgo_cdc_ch' SETTINGS mutations_sync = 2" >/dev/null 2>&1 || true

# 0.69.3: train MySQL mysnap (4-way consistent-snapshot binary delta) and mypar (M=4 parallel binlog dump).
docker exec apitap-bench-my mysql -uroot -pbench -N -e \
    "DROP TABLE IF EXISTS bench.pgo_cdc_ch_wide; \
     CREATE TABLE bench.pgo_cdc_ch_wide ( \
       id INT PRIMARY KEY, small_str VARCHAR(20), medium_str VARCHAR(100), large_str VARCHAR(500), \
       tiny_int SMALLINT, regular_int INT, big_int BIGINT, float_val DOUBLE, decimal_val DECIMAL(18,4), \
       bool_val TINYINT(1), date_val DATE, ts_val DATETIME(6), ts_tz_val DATETIME(6), \
       json_val LONGTEXT, extra_text LONGTEXT \
     ) DEFAULT CHARSET=utf8mb4; \
     INSERT INTO bench.pgo_cdc_ch_wide \
     SELECT id, small_str, medium_str, large_str, tiny_int, regular_int, big_int, \
            float_val, decimal_val, bool_val, date_val, ts_val, ts_tz_val, \
            CAST(json_val AS CHAR), extra_text \
     FROM bench.bench_my_1m WHERE id <= 150000;"
docker exec apitap-bench-ch clickhouse-client -q "DROP TABLE IF EXISTS default.pgo_cdc_ch_wide SYNC; ALTER TABLE default._apitap_state DELETE WHERE dest_table = 'pgo_cdc_ch_wide' SETTINGS mutations_sync = 2" >/dev/null 2>&1 || true
docker run --rm --network=host --cpus=4 --memory=2g \
    -v "$REPO/pgo-data":/pgodata -e LLVM_PROFILE_FILE=/pgodata/apitap-%m-%p.profraw \
    apitap-pgo:inst python -c "
import apitap
apitap.transfer('$MY?ssl-mode=disabled', '$CH', table='pgo_cdc_ch_wide', mode='log_based')"
docker exec apitap-bench-my mysql -uroot -pbench -N -e \
    "UPDATE bench.pgo_cdc_ch_wide SET regular_int = regular_int + 1, big_int = big_int + 10 WHERE id <= 120000; \
     UPDATE bench.pgo_cdc_ch_wide SET regular_int = regular_int + 1, big_int = big_int + 10 WHERE id <= 120000; \
     DELETE FROM bench.pgo_cdc_ch_wide WHERE id > 140000;"
docker run --rm --network=host --cpus=4 --memory=2g \
    -v "$REPO/pgo-data":/pgodata -e LLVM_PROFILE_FILE=/pgodata/apitap-%m-%p.profraw \
    apitap-pgo:inst python -c "
import apitap
apitap.transfer('$MY?ssl-mode=disabled', '$CH', table='pgo_cdc_ch_wide', mode='log_based')"
docker exec apitap-bench-my mysql -uroot -pbench -N -e \
    "UPDATE bench.pgo_cdc_ch_wide SET regular_int = regular_int + 1, big_int = big_int + 10 WHERE id <= 100000;"
docker run --rm --network=host --cpus=4 --memory=2g \
    -v "$REPO/pgo-data":/pgodata -e LLVM_PROFILE_FILE=/pgodata/apitap-%m-%p.profraw \
    -e APITAP_MY_SNAP_MIN_BYTES=999999999999 -e APITAP_MY_PAR_MIN_BYTES=1 \
    apitap-pgo:inst python -c "
import apitap
apitap.transfer('$MY?ssl-mode=disabled', '$CH', table='pgo_cdc_ch_wide', mode='log_based')"
docker exec apitap-bench-my mysql -uroot -pbench -N -e "DROP TABLE IF EXISTS bench.pgo_cdc_ch_wide;" >/dev/null 2>&1 || true
docker exec apitap-bench-ch clickhouse-client -q "DROP TABLE IF EXISTS default.pgo_cdc_ch_wide SYNC; ALTER TABLE default._apitap_state DELETE WHERE dest_table = 'pgo_cdc_ch_wide' SETTINGS mutations_sync = 2" >/dev/null 2>&1 || true

# 0.69.10: train MySQL -> Apache Iceberg log_based CDC (mysnap 0.5c plain/TLS + 4c + general binlog delta).
curl -s -X POST -H 'Content-Type: application/json' -d '{"namespace":["pgotrain"]}' http://127.0.0.1:8181/v1/namespaces >/dev/null 2>&1 || true
curl -s -X DELETE 'http://127.0.0.1:8181/v1/namespaces/pgotrain/tables/pgo_my_ice_wide?purgeRequested=true' >/dev/null 2>&1 || true
docker exec apitap-bench-my mysql -uroot -pbench -N -e \
    "DROP TABLE IF EXISTS bench.pgo_my_ice_wide; \
     CREATE TABLE bench.pgo_my_ice_wide ( \
       id INT PRIMARY KEY, small_str VARCHAR(20), medium_str VARCHAR(100), large_str VARCHAR(500), \
       tiny_int SMALLINT, regular_int INT, big_int BIGINT, float_val DOUBLE, decimal_val DECIMAL(18,4), \
       bool_val TINYINT(1), date_val DATE, ts_val DATETIME(6), ts_tz_val DATETIME(6), \
       json_val LONGTEXT, extra_text LONGTEXT \
     ) DEFAULT CHARSET=utf8mb4; \
     INSERT INTO bench.pgo_my_ice_wide \
     SELECT id, small_str, medium_str, large_str, tiny_int, regular_int, big_int, \
            float_val, decimal_val, bool_val, date_val, ts_val, ts_tz_val, \
            CAST(json_val AS CHAR), extra_text \
     FROM bench.bench_my_1m WHERE id <= 150000;"
docker run --rm --network=host --cpus=4 --memory=1g \
    -v "$REPO/pgo-data":/pgodata -e LLVM_PROFILE_FILE=/pgodata/apitap-%m-%p.profraw \
    apitap-pgo:inst python -c "
import apitap
apitap.transfer('$MY?ssl-mode=disabled', '$ICET', table='pgo_my_ice_wide', dest_table='pgo_my_ice_wide', mode='log_based')"
docker exec apitap-bench-my mysql -uroot -pbench -N -e \
    "UPDATE bench.pgo_my_ice_wide SET regular_int = regular_int + 1, big_int = big_int + 10, small_str = CONCAT('u0_', id % 1000) WHERE id <= 120000; \
     UPDATE bench.pgo_my_ice_wide SET regular_int = regular_int + 1, big_int = big_int + 10, small_str = CONCAT('u1_', id % 1000) WHERE id <= 120000; \
     DELETE FROM bench.pgo_my_ice_wide WHERE id > 140000;"
docker run --rm --network=host --cpus=0.5 --memory=256m --memory-swap=256m \
    -v "$REPO/pgo-data":/pgodata -e LLVM_PROFILE_FILE=/pgodata/apitap-%m-%p.profraw \
    apitap-pgo:inst python -c "
import apitap
apitap.transfer('$MY?ssl-mode=disabled', '$ICET', table='pgo_my_ice_wide', dest_table='pgo_my_ice_wide', mode='log_based')"
docker exec apitap-bench-my mysql -uroot -pbench -N -e \
    "UPDATE bench.pgo_my_ice_wide SET regular_int = regular_int + 1, big_int = big_int + 10 WHERE id <= 120000; \
     UPDATE bench.pgo_my_ice_wide SET regular_int = regular_int + 1, big_int = big_int + 10 WHERE id <= 120000;"
docker run --rm --network=host --cpus=0.5 --memory=256m --memory-swap=256m \
    -v "$REPO/pgo-data":/pgodata -e LLVM_PROFILE_FILE=/pgodata/apitap-%m-%p.profraw \
    apitap-pgo:inst python -c "
import apitap
apitap.transfer('$MY', '$ICET', table='pgo_my_ice_wide', dest_table='pgo_my_ice_wide', mode='log_based')"
docker exec apitap-bench-my mysql -uroot -pbench -N -e \
    "UPDATE bench.pgo_my_ice_wide SET regular_int = regular_int + 1 WHERE id <= 5000;"
docker run --rm --network=host --cpus=0.5 --memory=256m --memory-swap=256m \
    -v "$REPO/pgo-data":/pgodata -e LLVM_PROFILE_FILE=/pgodata/apitap-%m-%p.profraw \
    -e APITAP_MY_SNAP_CDC=0 apitap-pgo:inst python -c "
import apitap
apitap.transfer('$MY?ssl-mode=disabled', '$ICET', table='pgo_my_ice_wide', dest_table='pgo_my_ice_wide', mode='log_based')"
curl -s -X DELETE 'http://127.0.0.1:8181/v1/namespaces/pgotrain/tables/pgo_my_ice_wide?purgeRequested=true' >/dev/null 2>&1 || true
docker exec apitap-bench-my mysql -uroot -pbench -N -e "DROP TABLE IF EXISTS bench.pgo_my_ice_wide;" >/dev/null 2>&1 || true

# 0.72.0: train Iceberg composite-PK multi-column equality deletes, batched
# multi-window REST commits, push_text_cells/tuple, and manifest bounds.
curl -s -X DELETE 'http://127.0.0.1:8181/v1/namespaces/pgotrain/tables/pgo_cpk_ice?purgeRequested=true' >/dev/null 2>&1 || true
docker exec apitap-bench-pg-src psql -U postgres -d apitap_bench_src -Atc \
    "DROP TABLE IF EXISTS pgo_cpk_ice; \
     CREATE TABLE pgo_cpk_ice (tenant_id TEXT NOT NULL, id BIGINT NOT NULL, v INT, payload TEXT, PRIMARY KEY (tenant_id, id)); \
     INSERT INTO pgo_cpk_ice SELECT 't' || (g % 8), g, g % 100, repeat('x', 120) FROM generate_series(1, 20000) g;" >/dev/null
docker run --rm --network=host --cpus=0.5 --memory=256m --memory-swap=256m \
    -v "$REPO/pgo-data":/pgodata -e LLVM_PROFILE_FILE=/pgodata/apitap-%m-%p.profraw \
    apitap-pgo:inst python -c "
import apitap
apitap.transfer('$PS', '$ICET', table='public.pgo_cpk_ice', mode='log_based')"
docker exec apitap-bench-pg-src psql -U postgres -d apitap_bench_src -Atc \
    "UPDATE pgo_cpk_ice SET v = v + 1, payload = repeat('y', 160) WHERE id <= 12000; \
     DELETE FROM pgo_cpk_ice WHERE id > 18000;" >/dev/null
docker run --rm --network=host --cpus=0.5 --memory=256m --memory-swap=256m \
    -v "$REPO/pgo-data":/pgodata -e LLVM_PROFILE_FILE=/pgodata/apitap-%m-%p.profraw \
    -e APITAP_CDC_WINDOW_BYTES=1048576 \
    apitap-pgo:inst python -c "
import apitap
apitap.transfer('$PS', '$ICET', table='public.pgo_cpk_ice', mode='log_based')"
curl -s -X DELETE 'http://127.0.0.1:8181/v1/namespaces/pgotrain/tables/pgo_cpk_ice?purgeRequested=true' >/dev/null 2>&1 || true
docker exec apitap-bench-pg-src psql -U postgres -d apitap_bench_src -Atc \
    "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name LIKE 'apitap_%'; \
     DO \$\$ DECLARE r record; BEGIN FOR r IN SELECT pubname FROM pg_publication WHERE pubname IN (SELECT pubname FROM pg_publication_tables WHERE tablename = 'pgo_cpk_ice') LOOP EXECUTE format('DROP PUBLICATION IF EXISTS %I', r.pubname); END LOOP; END \$\$; \
     DROP TABLE IF EXISTS pgo_cpk_ice;" >/dev/null 2>&1 || true

# 0.67: apitap.sql() — star joins, semi-joins, staged plans (mem:// stages,
# decorrelated subqueries, LEFT JOIN, COUNT DISTINCT) and the incremental
# view's bootstrap + window are hot branches no transfer() runs. All 22 TPC-H
# queries twice at sf 0.1 across Postgres + MySQL, then one view cycle; the
# script loads and drops its own tables through DuckDB (no docker inside).
docker run --rm --network=host --cpus=4 --memory=2g \
    -v "$REPO/pgo-data":/pgodata -e LLVM_PROFILE_FILE=/pgodata/apitap-%m-%p.profraw \
    -v "$REPO/benchmarks":/bench:ro \
    apitap-pgo:inst python /bench/pgo_train_sql.py 0.1

# 0.69.4: train try_fused_join on 1M x 1M (both TLS and plaintext MySQL) so
# the staggered 4+4 direct-wire join loop is hot in the PGO profile.
docker run --rm --network=host --cpus=4 --memory=2g \
    -v "$REPO/pgo-data":/pgodata -e LLVM_PROFILE_FILE=/pgodata/apitap-%m-%p.profraw \
    apitap-pgo:inst python -c "
import apitap
q = 'SELECT b.small_str, COUNT(*), SUM(a.decimal_val) FROM pg.bench_data_1m a JOIN my.bench_my_1m b ON a.id = b.id GROUP BY 1'
for my_u in ('$MY', '$MY?ssl-mode=disabled'):
    apitap.sql(q, sources={'pg': '$PS', 'my': my_u}).to_polars()"

# 0.73.4: train Iceberg read() + fused zero-ArrowBatch star-join & multi-pass probe
# (try_build_direct_from_iceberg, try_probe_direct_agg_from_iceberg, StarDimLookup, RangeBufPools).
docker exec apitap-bench-pg-src psql -U postgres -d apitap_bench_src -Atc     "DROP TABLE IF EXISTS pgo_dim_u, pgo_dim_p;      CREATE TABLE pgo_dim_u AS SELECT g::int AS id, ('t' || (g % 4))::text AS tier FROM generate_series(1, 2000) g;      CREATE TABLE pgo_dim_p AS SELECT g::int AS id, ('c' || (g % 10))::text AS cat FROM generate_series(1, 200) g;" >/dev/null
for dtbl in pgo_dim_u pgo_dim_p; do
    curl -s -X DELETE "http://127.0.0.1:8181/v1/namespaces/pgotrain/tables/${dtbl}?purgeRequested=true" >/dev/null 2>&1 || true
    docker run --rm --network=host --cpus=2 --memory=512m         -v "$REPO/pgo-data":/pgodata -e LLVM_PROFILE_FILE=/pgodata/apitap-%m-%p.profraw         apitap-pgo:inst python -c "import apitap; apitap.transfer('$PS', '$ICET', table='public.$dtbl', dest_table='$dtbl')"
done
docker run --rm --network=host --cpus=0.5 --memory=256m --memory-swap=256m     -v "$REPO/pgo-data":/pgodata -e LLVM_PROFILE_FILE=/pgodata/apitap-%m-%p.profraw     apitap-pgo:inst python -c "
import apitap, pyarrow as pa
rdr = pa.RecordBatchReader.from_stream(apitap.read('$ICET', table='bench_data_1m', columns=['id', 'regular_int', 'decimal_val']))
assert sum(b.num_rows for b in rdr) == 1_000_000
for q in (
    'SELECT COUNT(*), SUM(decimal_val) FROM ice.bench_data_1m',
    'SELECT b.small_str, COUNT(*), SUM(a.decimal_val) FROM ice.bench_data_1m a JOIN ice.bench_my_1m b ON a.id = b.id GROUP BY b.small_str LIMIT 10',
    'SELECT u.tier, p.cat, COUNT(*), SUM(a.decimal_val) FROM ice.bench_data_1m a JOIN ice.pgo_dim_u u ON a.tiny_int = u.id JOIN ice.pgo_dim_p p ON a.tiny_int = p.id GROUP BY u.tier, p.cat LIMIT 10',
    'SELECT u.tier, p.cat, b.small_str, COUNT(*), SUM(a.decimal_val) FROM ice.bench_data_1m a JOIN ice.bench_my_1m b ON a.id = b.id JOIN ice.pgo_dim_u u ON a.tiny_int = u.id JOIN ice.pgo_dim_p p ON a.tiny_int = p.id GROUP BY u.tier, p.cat, b.small_str LIMIT 10',
):
    pa.RecordBatchReader.from_stream(apitap.sql(q, sources={'ice': '$ICET'})).read_all()
"
docker exec apitap-bench-pg-src psql -U postgres -d apitap_bench_src -Atc "DROP TABLE IF EXISTS pgo_dim_u, pgo_dim_p;" >/dev/null 2>&1 || true

# Purge temporary Iceberg/S3 training objects and MySQL binlogs before Phase 3.
for tbl in bench_data_1m bench_my_1m pgo_dim_u pgo_dim_p; do
    curl -s -X DELETE "http://127.0.0.1:8181/v1/namespaces/pgotrain/tables/${tbl}?purgeRequested=true" >/dev/null 2>&1 || true
done
docker exec apitap-bench-minio sh -c "rm -rf /data/apitap-bench/pgowh/pgotrain /data/apitap-bench/pgotrain" >/dev/null 2>&1 || true
docker exec apitap-bench-pg-dst psql -U postgres -d apitap_bench_dst -c "DROP TABLE IF EXISTS public.bench_data_1m, public.bench_my_1m; CHECKPOINT;" >/dev/null 2>&1 || true
docker exec apitap-bench-my-dst mysql -uroot -pbench bench -e "DROP TABLE IF EXISTS bench_data_1m, bench_my_1m;" >/dev/null 2>&1 || true
docker exec apitap-bench-ch clickhouse-client -q "DROP TABLE IF EXISTS default.bench_data_1m SYNC; DROP TABLE IF EXISTS default.bench_my_1m SYNC;" >/dev/null 2>&1 || true
for ctr in apitap-bench-my apitap-bench-my-dst apitap-bench-my-gtid; do
    docker exec "$ctr" mysql -uroot -pbench -e "FLUSH BINARY LOGS;" >/dev/null 2>&1 || true
    LAST=$(docker exec "$ctr" mysql -uroot -pbench -N -e "SHOW BINARY LOGS;" 2>/dev/null | tail -n 1 | awk '{print $1}')
    if [ -n "${LAST:-}" ]; then
        docker exec "$ctr" mysql -uroot -pbench -e "PURGE BINARY LOGS TO '$LAST';" >/dev/null 2>&1 || true
    fi
done

echo "== 3/3 merge + optimized build =="
docker run --rm --cpus=4 --memory=4g -v "$REPO":/io --entrypoint /bin/bash ghcr.io/pyo3/maturin -c \
    'rustup component add llvm-tools-preview >/dev/null 2>&1; \
     $(find /root/.rustup -name llvm-profdata | head -1) merge -o /io/merged.profdata /io/pgo-data/*.profraw && \
     rm -rf /io/pgo-data /io/target'
find crates py-apitap vendor -name '*.rs' -exec touch {} +
sudo -n rm -f benchmarks/wheels/*.whl 2>/dev/null || rm -f benchmarks/wheels/*.whl 2>/dev/null || true
docker run --rm --cpus=4 --memory=6g -v "$REPO":/io -v apitap-bench-cargo:/root/.cargo/registry \
    -e RUSTFLAGS="-Cprofile-use=/io/merged.profdata" \
    ghcr.io/pyo3/maturin build --release -m py-apitap/Cargo.toml -o benchmarks/wheels
echo "PGO wheel: $(ls benchmarks/wheels/*.whl)"
# Release check: the wheel links nothing its manylinux tag does not allow.
bash benchmarks/check-wheel-symbols.sh "$(ls benchmarks/wheels/*.whl)"
