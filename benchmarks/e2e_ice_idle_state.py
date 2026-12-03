"""An idle Iceberg append after a replace stores its bootstrapped watermark.

A replace writes no watermark (by design), and a run that moved 0 rows
committed nothing, so every idle append after a replace re-derived its
watermark from every data file's footer, forever: 16 footer GETs + 4
metadata GETs per run on a 2-file table, growing with the file count
(round I, QA D5). Since round I such a run stores the watermark it derived
as a properties-only commit (no snapshot), guarded by the snapshot it read.

Proof (pg -> iceberg): replace of 1000 rows; idle append on cursor ts ->
0 rows, NO new snapshot, and the table now carries the watermark property
equal to the source max; 10 newer rows -> the next append moves exactly 10;
the table equals the source.
"""
import json
import subprocess
import urllib.request

import apitap

SRC = "postgres://postgres:bench@127.0.0.1:5544/apitap_bench_src"
NS = "cdc_e2e"
ICE = (f"iceberg://127.0.0.1:8181/{NS}?endpoint=http://127.0.0.1:9100"
       "&access_key_id=bench&secret_access_key=benchbench")
T = "ice_idle_state"
URL = f"http://127.0.0.1:8181/v1/namespaces/{NS}/tables/{T}"


def pg(sql):
    o = subprocess.run(["docker", "exec", "-i", "apitap-bench-pg-src", "psql", "-U", "postgres", "-d",
                        "apitap_bench_src", "-v", "ON_ERROR_STOP=1", "-Atq"],
                       input=sql, capture_output=True, text=True)
    if o.returncode:
        raise RuntimeError(o.stderr)
    return o.stdout.strip()


def drop_ice():
    req = urllib.request.Request(f"{URL}?purgeRequested=true", method="DELETE")
    try:
        urllib.request.urlopen(req)
    except Exception:  # noqa: BLE001 — absent is fine
        pass


def meta():
    with urllib.request.urlopen(URL) as r:
        return json.load(r)["metadata"]


def append():
    return apitap.transfer(SRC, ICE, table=f"public.{T}", mode="append", cursor="ts").rows


def main():
    drop_ice()
    pg(f"DROP TABLE IF EXISTS {T}")
    try:
        pg(f"CREATE TABLE {T} (id int PRIMARY KEY, ts timestamp NOT NULL, v text);"
           f"INSERT INTO {T} SELECT i, '2026-01-01'::timestamp + make_interval(secs => i), 'v' "
           f"FROM generate_series(1, 1000) i;")
        apitap.transfer(SRC, ICE, table=f"public.{T}", mode="replace")
        m = meta()
        assert not any(k.startswith("apitap.watermark") for k in m.get("properties", {})), \
            "(rig) a replace writes no watermark"
        s0 = m.get("current-snapshot-id")
        got = append()
        assert got == 0, f"idle append moved {got} rows"
        m = meta()
        assert m.get("current-snapshot-id") == s0, "the idle append committed a snapshot"
        wm = {k: v for k, v in m.get("properties", {}).items() if k.startswith("apitap.watermark.")}
        assert len(wm) == 1, f"the idle append stored no watermark: {sorted(m.get('properties', {}))}"
        want = pg(f"SELECT to_char(max(ts), 'YYYY-MM-DD HH24:MI:SS') FROM {T}")
        assert list(wm.values())[0] == want, f"stored watermark {wm}, source max {want}"
        print(f"  idle append after replace: 0 rows, no snapshot, watermark stored = {want}")
        pg(f"INSERT INTO {T} SELECT i, '2026-02-01'::timestamp + make_interval(secs => i), 'new' "
           f"FROM generate_series(1001, 1010) i;")
        got = append()
        assert got == 10, f"the next append moved {got} rows, want 10"
        import duckdb
        d = duckdb.connect()
        d.execute("INSTALL iceberg; LOAD iceberg;")
        d.execute("SET s3_endpoint='127.0.0.1:9100'; SET s3_use_ssl=false; SET s3_url_style='path'; "
                  "SET s3_access_key_id='bench'; SET s3_secret_access_key='benchbench'; "
                  "SET s3_region='us-east-1';")
        with urllib.request.urlopen(URL) as r:
            loc = json.load(r)["metadata-location"]
        n, u = d.execute(f"SELECT count(*), count(DISTINCT id) FROM iceberg_scan('{loc}')").fetchone()
        assert (n, u) == (1010, 1010), f"the table holds {n} rows ({u} distinct ids), want 1010"
        print("  the next append moved exactly the 10 new rows; 1010 rows, ids unique")
    finally:
        drop_ice()
        pg(f"DROP TABLE IF EXISTS {T}")
    print("✓ an idle Iceberg append after a replace stores its bootstrapped watermark")


if __name__ == "__main__":
    main()
