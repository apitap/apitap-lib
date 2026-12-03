"""A first Iceberg run that fails before its commit leaves no table behind.

prepare creates the destination table before a byte moves; a run that then
failed (a value the lane refuses, a dropped source) left that table in the
catalog with a schema and no snapshot, which readers then met as an empty
table and the next run had to align with (round I, QA D4). Since round I a
failed run that created the table and never committed takes it back.

Proof (pg -> iceberg): a source whose 2nd row holds numeric 'NaN' (refused
loudly by the parquet lane) into a table that does not exist: the run fails,
and the catalog has no such table. A good source into the same name then
lands normally.
"""
import subprocess
import urllib.error
import urllib.request

import apitap

SRC = "postgres://postgres:bench@127.0.0.1:5544/apitap_bench_src"
NS = "cdc_e2e"
ICE = (f"iceberg://127.0.0.1:8181/{NS}?endpoint=http://127.0.0.1:9100"
       "&access_key_id=bench&secret_access_key=benchbench")
T = "ice_failed_first_run"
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
    req = urllib.request.Request(f"{URL}?purgeRequested=true", method="DELETE")
    try:
        urllib.request.urlopen(req)
    except Exception:  # noqa: BLE001 — absent is fine
        pass


def main():
    drop_ice()
    pg(f"DROP TABLE IF EXISTS {T}")
    try:
        pg(f"CREATE TABLE {T} (id int PRIMARY KEY, n numeric(18,4));"
           f"INSERT INTO {T} VALUES (1, 1.5), (2, 'NaN'), (3, 2.5);")
        assert not exists(), "(rig) the destination must not exist yet"
        try:
            apitap.transfer(SRC, ICE, table=f"public.{T}", mode="replace")
            raise AssertionError("(rig) the NaN row must fail the run")
        except RuntimeError as e:
            assert "NaN" in str(e), f"(rig) failed for another reason: {e}"
        assert not exists(), "the failed first run left its empty table in the catalog"
        print("  a first run refused mid-load: no table left in the catalog")
        pg(f"DELETE FROM {T} WHERE id = 2")
        r = apitap.transfer(SRC, ICE, table=f"public.{T}", mode="replace")
        assert r.rows == 2 and exists(), f"the next run did not land: {r.rows}"
        print("  the next run lands normally: 2 rows")
    finally:
        drop_ice()
        pg(f"DROP TABLE IF EXISTS {T}")
    print("✓ a first Iceberg run that fails before its commit leaves no table behind")


if __name__ == "__main__":
    main()
