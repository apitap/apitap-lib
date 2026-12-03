"""A replace split into ctid spans reads one table state while rows are being inserted.

Round I: a transfer without a delta now splits a Postgres read by ctid page
ranges (TID Range Scan) instead of int-PK ranges, which the planner had turned
into one full-heap seq scan per span on a large table. The spans still share
one exported snapshot and the last span stays open-ended, so a concurrent
writer can neither lose nor duplicate a row.

Proof (pg -> iceberg, parallel=4 so the read splits): 1M rows (fillfactor 100,
so an UPDATE moves the row to another page); while the replace runs, a writer
inserts batches of new rows AND updates batches of random existing rows (each
update appends '+' to v, moving the tuple). A span set without one shared
snapshot reads a moved row twice (old page early, new page late) or not at
all; overlapping page bounds read a boundary page twice. The destination must
hold every row that existed before the run exactly once, no id twice, each
v = the original value plus some number of '+'; its count lies between the
count before the run and the count after. RED by mutation (scratch builds,
not shipped): spans without the shared snapshot; overlapping page bounds.
"""
import json
import subprocess
import threading
import time
import urllib.request

import apitap

SRC = "postgres://postgres:bench@127.0.0.1:5544/apitap_bench_src"
NS = "cdc_e2e"
ICE = (f"iceberg://127.0.0.1:8181/{NS}?endpoint=http://127.0.0.1:9100"
       "&access_key_id=bench&secret_access_key=benchbench")
T = "ice_ctid_concurrent"
URL = f"http://127.0.0.1:8181/v1/namespaces/{NS}/tables/{T}"


def pg(sql):
    o = subprocess.run(["docker", "exec", "-i", "apitap-bench-pg-src", "psql", "-U", "postgres", "-d",
                        "apitap_bench_src", "-v", "ON_ERROR_STOP=1", "-Atq"],
                       input=sql, capture_output=True, text=True)
    if o.returncode:
        raise RuntimeError(o.stderr)
    return o.stdout.strip()


def drop_ice():
    try:
        urllib.request.urlopen(urllib.request.Request(f"{URL}?purgeRequested=true", method="DELETE"))
    except Exception:  # noqa: BLE001 — absent is fine
        pass


def dest_rows():
    import duckdb
    d = duckdb.connect()
    d.execute("INSTALL iceberg; LOAD iceberg; SET threads=2; SET memory_limit='1GB';")
    d.execute("SET s3_endpoint='127.0.0.1:9100'; SET s3_use_ssl=false; SET s3_url_style='path'; "
              "SET s3_access_key_id='bench'; SET s3_secret_access_key='benchbench'; SET s3_region='us-east-1';")
    with urllib.request.urlopen(URL) as r:
        loc = json.load(r)["metadata-location"]
    return d.execute(f"SELECT id, v FROM iceberg_scan('{loc}')").fetchall()


def main():
    drop_ice()
    pg(f"DROP TABLE IF EXISTS {T}")
    w = None
    try:
        pg(f"CREATE TABLE {T} (id bigint PRIMARY KEY, v text) WITH (fillfactor = 100);"
           f"INSERT INTO {T} SELECT i, repeat('x', 40) || i FROM generate_series(1, 1000000) i;"
           f"ANALYZE {T};")
        before = int(pg(f"SELECT count(*) FROM {T}"))
        stop = threading.Event()

        def writer():
            n = 1000000
            k = 0
            while not stop.is_set():
                pg(f"INSERT INTO {T} SELECT i, 'late ' || i FROM generate_series({n + 1}, {n + 2000}) i;"
                   f"UPDATE {T} SET v = v || '+' WHERE id % 97 = {k % 97} AND id <= 1000000;")
                n += 2000
                k += 1

        w = threading.Thread(target=writer, daemon=True)
        w.start()
        r = apitap.transfer(SRC, ICE, table=f"public.{T}", mode="replace", parallel=4)
        stop.set()
        w.join()
        after = int(pg(f"SELECT count(*) FROM {T}"))
        assert r.parallel > 1, f"(rig) the read must split: parallel={r.parallel}"
        got = dest_rows()
        ids = [i for i, _ in got]
        assert len(ids) == len(set(ids)), f"{len(ids) - len(set(ids))} ids landed twice"
        assert before <= len(ids) <= after, f"{len(ids)} rows, outside [{before}, {after}]"
        missing = set(range(1, before + 1)) - set(ids)
        assert not missing, f"{len(missing)} rows that existed before the run are missing, e.g. {sorted(missing)[:5]}"
        def ok(i, v):
            base = ("x" * 40 + str(i)) if i <= 1000000 else f"late {i}"
            return v.startswith(base) and set(v[len(base):]) <= {"+"}
        bad = [i for i, v in got if not ok(i, v)]
        assert not bad, f"{len(bad)} rows hold a value the source never had, e.g. {bad[:5]}"
        print(f"  replace with parallel={r.parallel} under concurrent inserts: {len(ids)} rows "
              f"(before {before}, after {after}), none lost, none twice, all equal to the source")
    finally:
        drop_ice()
        pg(f"DROP TABLE IF EXISTS {T}")
    print("✓ a ctid-split replace reads one table state while rows are being inserted")


if __name__ == "__main__":
    main()
