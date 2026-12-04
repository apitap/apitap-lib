"""An idle Iceberg merge moves 0 rows and commits nothing; a real boundary change still lands.

Merge selects `cursor >= watermark` by design (a tie is never skipped), so an
idle merge re-read the rows at the watermark on every run and committed them
again: 1 data file + 1 equality-delete file + a snapshot per run, forever, and
one such commit makes pyiceberg 0.12 refuse the table (round I, QA D3 / L7).
Since round I the commit stores the boundary rows' count and tuple hash
(`apitap.watermark-tie.<src>`); a merge whose whole delta IS that boundary
commits nothing.

Proof (pg -> iceberg), 1000 rows, 4 of them tied at the max cursor:
1. merge (bootstrap): 1000 rows; the first steady merge moves the 4 boundary
   rows once and stores the tie.
2. three idle merges: 0 rows each, the snapshot id never changes.
3. a late row AT the watermark: the merge moves the 5 boundary rows, a new
   snapshot lands; the next idle merge is 0.
4. a boundary row changed in place (cursor unchanged): moves 5, lands; next 0.
5. the tie property removed (a table written by 0.68.0): one merge moves the
   5 boundary rows as before, then idle merges are 0 again.
The table holds the source exactly: 1001 rows, ids unique, every v equal.
"""
import json
import subprocess
import urllib.request

import apitap

SRC = "postgres://postgres:bench@127.0.0.1:5544/apitap_bench_src"
NS = "cdc_e2e"
ICE = (f"iceberg://127.0.0.1:8181/{NS}?endpoint=http://127.0.0.1:9100"
       "&access_key_id=bench&secret_access_key=benchbench")
T = "ice_idle_merge"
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
        return json.load(r)


def snap():
    return meta()["metadata"].get("current-snapshot-id")


def merge():
    return apitap.transfer(SRC, ICE, table=f"public.{T}", mode="merge", cursor="ts").rows


def table_rows():
    import duckdb
    d = duckdb.connect()
    d.execute("INSTALL iceberg; LOAD iceberg;")
    d.execute("SET s3_endpoint='127.0.0.1:9100'; SET s3_use_ssl=false; SET s3_url_style='path'; "
              "SET s3_access_key_id='bench'; SET s3_secret_access_key='benchbench'; SET s3_region='us-east-1';")
    loc = meta()["metadata-location"]
    return d.execute(f"SELECT id, v FROM iceberg_scan('{loc}') ORDER BY id").fetchall()


def idle(label, n=3):
    before = snap()
    for k in range(n):
        got = merge()
        assert got == 0, f"[{label}] idle merge #{k + 1} moved {got} rows, want 0"
        assert snap() == before, f"[{label}] idle merge #{k + 1} committed a snapshot"
    print(f"  [{label}] {n} idle merges: 0 rows, no new snapshot")


def moved(label, want):
    before = snap()
    got = merge()
    assert got == want, f"[{label}] merge moved {got} rows, want {want}"
    assert snap() != before, f"[{label}] the change did not commit"
    print(f"  [{label}] merge moved {got} rows and committed")


def main():
    drop_ice()
    pg(f"DROP TABLE IF EXISTS {T}")
    try:
        pg(f"CREATE TABLE {T} (id int PRIMARY KEY, ts timestamptz NOT NULL, v text);"
           f"INSERT INTO {T} SELECT i, '2026-01-01'::timestamptz + make_interval(secs => least(i, 997)), "
           f"'v' || i FROM generate_series(1, 1000) i;")  # ids 997..1000 share the max ts
        ties = int(pg(f"SELECT count(*) FROM {T} WHERE ts = (SELECT max(ts) FROM {T})"))
        assert ties == 4, f"(rig) {ties} rows at the max cursor"
        got = merge()
        assert got == 1000, f"bootstrap merge moved {got}"
        # The bootstrap lands as an overwrite and stores no tie; the first
        # steady merge re-reads the 4 boundary rows once (today's behaviour)
        # and stores it.
        moved("first steady merge, no tie stored yet", 4)
        props = meta()["metadata"].get("properties", {})
        assert any(k.startswith("apitap.watermark-tie.") for k in props), \
            f"the merge stored no tie property: {sorted(props)}"
        idle("steady")
        pg(f"INSERT INTO {T} VALUES (1001, (SELECT max(ts) FROM {T}), 'late')")
        moved("late row at the watermark", 5)
        idle("after the late row", 1)
        pg(f"UPDATE {T} SET v = 'changed' WHERE id = 998")
        moved("boundary row changed in place", 5)
        idle("after the change", 1)
        m = meta()["metadata"]
        keys = [k for k in m.get("properties", {}) if k.startswith("apitap.watermark-tie.")]
        body = json.dumps({"requirements": [], "updates": [{"action": "remove-properties", "removals": keys}]})
        urllib.request.urlopen(urllib.request.Request(URL, data=body.encode(), method="POST",
                                                      headers={"Content-Type": "application/json"})).read()
        moved("no tie stored (a 0.68.0 table)", 5)
        idle("after re-seeding the tie")
        want = [tuple(r.split("|")) for r in pg(f"SELECT id, v FROM {T} ORDER BY id").splitlines()]
        got = [(str(i), v) for i, v in table_rows()]
        assert got == want, f"the table differs from the source: {len(got)} vs {len(want)} rows"
        print(f"  the table equals the source: {len(got)} rows, ids unique")
    finally:
        drop_ice()
        pg(f"DROP TABLE IF EXISTS {T}")
    print("✓ an idle Iceberg merge moves 0 rows and commits nothing; boundary changes still land")


if __name__ == "__main__":
    main()
