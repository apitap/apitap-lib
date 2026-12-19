"""`int_encoding=delta` on an iceberg:// URL writes DELTA pages; the default never does.

Round I chose adaptive dictionary + PLAIN as every lane's default: Spark with
Iceberg < 1.10 (vectorized reads, its default) refuses DELTA_BINARY_PACKED
pages. DELTA, which makes sequential ints and timestamps several times smaller
and faster to write, is an explicit opt-in on the Iceberg destination only:
`iceberg://…?int_encoding=delta`.

Proof (pg -> iceberg), 50k rows (unique id, rising timestamp, low-cardinality
code, text):
1. `int_encoding=fast` is refused before anything moves: no table appears.
2. Default URL: no column chunk carries DELTA_BINARY_PACKED.
3. `int_encoding=delta`: id and ts carry DELTA_BINARY_PACKED, code keeps its
   dictionary, text has no DELTA; the table equals the source (count, sums).
"""
import json
import subprocess
import urllib.error
import urllib.request

import apitap

SRC = "postgres://postgres:bench@127.0.0.1:5544/apitap_bench_src"
NS = "cdc_e2e"
BASE = (f"iceberg://127.0.0.1:8181/{NS}?endpoint=http://127.0.0.1:9100"
        "&access_key_id=bench&secret_access_key=benchbench")
T = "ice_int_encoding"
URL = f"http://127.0.0.1:8181/v1/namespaces/{NS}/tables/{T}"


def pg(sql):
    o = subprocess.run(["docker", "exec", "-i", "apitap-bench-pg-src", "psql", "-U", "postgres", "-d",
                        "apitap_bench_src", "-v", "ON_ERROR_STOP=1", "-Atq"],
                       input=sql, capture_output=True, text=True)
    if o.returncode:
        raise RuntimeError(o.stderr)
    return o.stdout.strip()


def exists():
    try:
        urllib.request.urlopen(URL).read()
        return True
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return False
        raise


def drop_ice():
    try:
        urllib.request.urlopen(urllib.request.Request(f"{URL}?purgeRequested=true", method="DELETE"))
    except Exception:  # noqa: BLE001 — absent is fine
        pass


def duck():
    import duckdb
    d = duckdb.connect()
    d.execute("INSTALL iceberg; LOAD iceberg; SET threads=2; SET memory_limit='1GB';")
    d.execute("SET s3_endpoint='127.0.0.1:9100'; SET s3_use_ssl=false; SET s3_url_style='path'; "
              "SET s3_access_key_id='bench'; SET s3_secret_access_key='benchbench'; SET s3_region='us-east-1';")
    with urllib.request.urlopen(URL) as r:
        loc = json.load(r)["metadata-location"]
    return d, loc


def encodings():
    """{column: set of encodings} over every live data file of the current snapshot."""
    import pyarrow.parquet as pq
    from pyarrow import fs as pafs
    d, loc = duck()
    paths = [r[0] for r in d.execute(
        f"SELECT file_path FROM iceberg_metadata('{loc}') WHERE status != 'DELETED' "
        f"AND (content = 'DATA' OR (manifest_content = 'DATA' AND content = 'EXISTING'))").fetchall()]
    assert paths, "(rig) no data file listed"
    s3 = pafs.S3FileSystem(access_key="bench", secret_key="benchbench", endpoint_override="127.0.0.1:9100",
                           scheme="http", region="us-east-1")
    out = {}
    for p in paths:
        with s3.open_input_file(p.split("s3://", 1)[1]) as f:
            md = pq.ParquetFile(f).metadata
        for g in range(md.num_row_groups):
            for c in range(md.num_columns):
                cc = md.row_group(g).column(c)
                out.setdefault(cc.path_in_schema, set()).update(cc.encodings)
    return out


def scan():
    d, loc = duck()
    return d.execute(f"SELECT count(*), sum(id), sum(code), sum(length(t)), "
                     f"sum(epoch_us(ts)) FROM iceberg_scan('{loc}')").fetchone()


def main():
    drop_ice()
    pg(f"DROP TABLE IF EXISTS {T}")
    try:
        pg(f"CREATE TABLE {T} (id bigint PRIMARY KEY, ts timestamp NOT NULL, code int, t text);"
           f"INSERT INTO {T} SELECT i, '2026-01-01'::timestamp + make_interval(secs => i), i % 5, 'row ' || i "
           f"FROM generate_series(1, 50000) i;")
        try:
            apitap.transfer(SRC, BASE + "&int_encoding=fast", table=f"public.{T}", mode="replace")
            raise AssertionError("int_encoding=fast was accepted")
        except (RuntimeError, ValueError) as e:
            assert "int_encoding='fast'" in str(e), f"refused for another reason: {e}"
        assert not exists(), "a refused int_encoding still created the table"
        print("  int_encoding=fast: refused before anything moved")

        apitap.transfer(SRC, BASE, table=f"public.{T}", mode="replace")
        enc = encodings()
        assert not any("DELTA_BINARY_PACKED" in e for e in enc.values()), f"default wrote DELTA: {enc}"
        print("  default URL: no DELTA_BINARY_PACKED page")

        apitap.transfer(SRC, BASE + "&int_encoding=delta", table=f"public.{T}", mode="replace")
        enc = encodings()
        for c in ("id", "ts"):
            assert "DELTA_BINARY_PACKED" in enc[c], f"{c}: {enc[c]}"
        assert "DELTA_BINARY_PACKED" not in enc["t"], f"t: {enc['t']}"
        assert enc["code"] & {"RLE_DICTIONARY", "PLAIN_DICTIONARY"}, f"code lost its dictionary: {enc['code']}"
        want = pg(f"SELECT count(*), sum(id), sum(code), sum(length(t)), "
                  f"sum((extract(epoch from ts) * 1000000)::bigint) FROM {T}").split("|")
        got = [str(x) for x in scan()]
        assert got == want, f"the table differs from the source: {got} vs {want}"
        print("  int_encoding=delta: id/ts DELTA, code dictionary, text PLAIN; table equals the source")
    finally:
        drop_ice()
        pg(f"DROP TABLE IF EXISTS {T}")
    print("✓ int_encoding=delta on an iceberg:// URL writes DELTA pages; the default never does")


if __name__ == "__main__":
    main()
