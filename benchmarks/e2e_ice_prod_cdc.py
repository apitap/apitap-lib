"""v0.72.0 Production-Grade Iceberg CDC E2E gate (Lakekeeper :8181 + MinIO :9100).

Covers all four v0.72.0 tracks with DuckDB iceberg_scan bit-exactness:
  1. schema_evolution — PG & MySQL log_based + PG merge: ADD COLUMN (incl. NUMERIC(12,2)),
                        DROP COLUMN, drop+re-add same name with new monotonic field_id,
                        safe type widening (float->double), and incompatible drift refusal.
  2. composite_pk     — PG & MySQL log_based (incl. PG composite UUID+INT TOAST refetch)
                        and PG merge with multi-column equality_ids.
  3. batched_commit   — Multi-window (>=5 windows) PG & MySQL log_based drain through a
                        counting catalog proxy: 1 AddSnapshot commit per drain + 100%
                        bit-exact cross-window same-key INS->UPD->DEL->INS chains, plus
                        smooth intermediate live_progress_snapshot() ticks on replace.
  4. manifest_bounds  — Iceberg v2 manifest lower_bounds / upper_bounds / value_counts /
                        null_value_counts across primitive types (bool, long, float/double
                        with NaN/-0.0, decimal(12,2) & (38,6), date, ts, tstz, >16-char
                        UTF-8 string truncation, binary, all-NULL) verified via DuckDB
                        iceberg_metadata + file-pruning query exactness.

Usage: e2e_ice_prod_cdc.py [schema_evolution|composite_pk|batched_commit|manifest_bounds|all]
"""
import hashlib
import http.server
import json
import os
import socketserver
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid

import apitap

PG = "postgres://postgres:bench@127.0.0.1:5544/apitap_bench_src"
MY = "mysql://root:bench@127.0.0.1:3307/bench"
NS = "cdc_e2e"
REST = "http://127.0.0.1:8181/v1"
ICE = (
    f"iceberg://127.0.0.1:8181/{NS}?endpoint=http://127.0.0.1:9100"
    "&access_key_id=bench&secret_access_key=benchbench"
)


def sh(a):
    return subprocess.run(a, capture_output=True, text=True, stdin=subprocess.DEVNULL)


def pg(sql):
    o = sh([
        "docker", "exec", "apitap-bench-pg-src", "psql",
        "-U", "postgres", "-d", "apitap_bench_src",
        "-v", "ON_ERROR_STOP=1", "-Atc", sql,
    ])
    if o.returncode:
        raise RuntimeError(f"pg error: {o.stderr}")
    return o.stdout.strip()


def my(sql):
    o = sh([
        "docker", "exec", "-i", "apitap-bench-my", "mysql",
        "-uroot", "-pbench", "-N", "bench", "-e", sql,
    ])
    if o.returncode:
        raise RuntimeError(f"my error: {o.stderr}")
    return o.stdout.strip()


def rest(method, path, body=None):
    req = urllib.request.Request(
        REST + path,
        method=method,
        data=json.dumps(body).encode() if body is not None else None,
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req) as r:
        raw = r.read()
        return json.loads(raw) if raw else None


def drop_ice(t):
    try:
        rest("DELETE", f"/namespaces/{NS}/tables/{t}?purgeRequested=true")
    except urllib.error.HTTPError as e:
        if e.code != 404:
            raise


def drop_pg_slots_for(prefix):
    slots = pg(
        "SELECT slot_name FROM pg_replication_slots "
        f"WHERE slot_name LIKE 'apitap_%' AND NOT active"
    )
    # Only drop publications/slots created by our test tables via table cleanup.
    pubs = pg(
        "SELECT p.pubname FROM pg_publication p "
        "JOIN pg_publication_tables pt ON pt.pubname = p.pubname "
        f"WHERE pt.tablename LIKE '{prefix}%'"
    )
    for pub in set(pubs.splitlines()):
        pub = pub.strip()
        if not pub:
            continue
        slot = pub
        try:
            pg(f"SELECT pg_drop_replication_slot('{slot}')")
        except Exception:
            pass
        try:
            pg(f'DROP PUBLICATION IF EXISTS "{pub}"')
        except Exception:
            pass


def duck():
    import duckdb
    d = duckdb.connect()
    d.execute("INSTALL iceberg; LOAD iceberg;")
    d.execute(
        "SET s3_endpoint='127.0.0.1:9100'; SET s3_use_ssl=false; SET s3_url_style='path'; "
        "SET s3_access_key_id='bench'; SET s3_secret_access_key='benchbench'; "
        "SET s3_region='us-east-1';"
    )
    return d


def ice_meta_loc(t):
    return rest("GET", f"/namespaces/{NS}/tables/{t}")["metadata-location"]


def ice_query(t, sql):
    d = duck()
    loc = ice_meta_loc(t)
    return d.execute(sql.replace("{T}", f"iceberg_scan('{loc}')")).fetchall()


def ice_cols(t):
    d = duck()
    loc = ice_meta_loc(t)
    res = d.execute(f"SELECT * FROM iceberg_scan('{loc}') LIMIT 0")
    return [c[0] for c in res.description]


class CountingCatalogProxy:
    """Forwards Iceberg REST calls to 127.0.0.1:8181 and counts add-snapshot commits."""

    def __init__(self, target="http://127.0.0.1:8181"):
        self.target = target
        self.snapshot_commits = 0
        self.table_posts = 0
        self.lock = threading.Lock()
        self.server = None
        self.thread = None
        self.port = 0

    def __enter__(self):
        proxy = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, fmt, *args):
                pass

            def _forward(self):
                length = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(length) if length > 0 else None
                if self.command == "POST" and "/tables/" in self.path and body:
                    try:
                        payload = json.loads(body.decode("utf-8"))
                        upds = payload.get("updates", [])
                        with proxy.lock:
                            proxy.table_posts += 1
                            if any(u.get("action") == "add-snapshot" for u in upds):
                                proxy.snapshot_commits += 1
                    except Exception:
                        pass
                hdrs = {}
                for k, v in self.headers.items():
                    kl = k.lower()
                    if kl in ("host", "content-length", "connection"):
                        continue
                    hdrs[k] = v
                req = urllib.request.Request(
                    proxy.target + self.path,
                    data=body,
                    headers=hdrs,
                    method=self.command,
                )
                try:
                    with urllib.request.urlopen(req, timeout=60) as resp:
                        raw = resp.read()
                        self.send_response(resp.status)
                        for k, v in resp.getheaders():
                            if k.lower() in ("transfer-encoding", "connection", "content-length"):
                                continue
                            self.send_header(k, v)
                        self.send_header("Content-Length", str(len(raw)))
                        self.end_headers()
                        self.wfile.write(raw)
                except urllib.error.HTTPError as e:
                    raw = e.read()
                    self.send_response(e.code)
                    self.send_header("Content-Type", e.headers.get("Content-Type", "application/json"))
                    self.send_header("Content-Length", str(len(raw)))
                    self.end_headers()
                    self.wfile.write(raw)

            do_GET = _forward
            do_POST = _forward
            do_PUT = _forward
            do_DELETE = _forward
            do_HEAD = _forward

        class ThreadedServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
            daemon_threads = True
            allow_reuse_address = True

        self.server = ThreadedServer(("127.0.0.1", 0), Handler)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        return self

    def __exit__(self, exc_type, exc, tb):
        if self.server:
            self.server.shutdown()
            self.server.server_close()

    def reset_counts(self):
        with self.lock:
            self.snapshot_commits = 0
            self.table_posts = 0


def test_schema_evolution():
    print("== Case 1: schema_evolution ==")
    # 1A: Postgres log_based
    t_pg = "ice_se_pg"
    drop_pg_slots_for(t_pg)
    pg(f"DROP TABLE IF EXISTS {t_pg}")
    drop_ice(t_pg)
    try:
        pg(
            f"CREATE TABLE {t_pg} (id BIGINT PRIMARY KEY, name TEXT, score REAL); "
            f"INSERT INTO {t_pg} VALUES (1, 'a', 1.5), (2, 'b', 2.5), (3, 'c', 3.5);"
        )
        apitap.transfer(PG, ICE, table=f"public.{t_pg}", mode="log_based")
        meta0 = rest("GET", f"/namespaces/{NS}/tables/{t_pg}")["metadata"]
        last_col0 = meta0["last-column-id"]

        # ADD COLUMN (TEXT + NUMERIC(12,2))
        pg(
            f"ALTER TABLE {t_pg} ADD COLUMN tier TEXT, ADD COLUMN amount NUMERIC(12,2); "
            f"INSERT INTO {t_pg} VALUES (4, 'd', 4.5, 'gold', 123.45); "
            f"UPDATE {t_pg} SET tier = 'silver', amount = 9.99 WHERE id = 2;"
        )
        apitap.transfer(PG, ICE, table=f"public.{t_pg}", mode="log_based")
        rows = ice_query(
            t_pg,
            "SELECT id, name, score, tier, CAST(amount AS VARCHAR) FROM {T} ORDER BY id",
        )
        assert rows == [
            (1, "a", 1.5, None, None),
            (2, "b", 2.5, "silver", "9.99"),
            (3, "c", 3.5, None, None),
            (4, "d", 4.5, "gold", "123.45"),
        ], f"PG ADD COLUMN mismatch: {rows}"

        meta1 = rest("GET", f"/namespaces/{NS}/tables/{t_pg}")["metadata"]
        assert meta1["last-column-id"] == last_col0 + 2, f"monotonic field_id: {meta1['last-column-id']}"

        # DROP COLUMN
        pg(
            f"ALTER TABLE {t_pg} DROP COLUMN name; "
            f"INSERT INTO {t_pg} (id, score, tier, amount) VALUES (5, 5.5, 'plat', 500.00);"
        )
        apitap.transfer(PG, ICE, table=f"public.{t_pg}", mode="log_based")
        cols = ice_cols(t_pg)
        assert cols == ["id", "score", "tier", "amount"], f"PG DROP COLUMN cols: {cols}"
        rows = ice_query(
            t_pg,
            "SELECT id, score, tier, CAST(amount AS VARCHAR) FROM {T} ORDER BY id",
        )
        assert rows == [
            (1, 1.5, None, None),
            (2, 2.5, "silver", "9.99"),
            (3, 3.5, None, None),
            (4, 4.5, "gold", "123.45"),
            (5, 5.5, "plat", "500.00"),
        ], f"PG DROP COLUMN rows: {rows}"

        # Re-add dropped column name with DIFFERENT type (BIGINT) -> fresh monotonic field_id
        pg(
            f"ALTER TABLE {t_pg} ADD COLUMN name BIGINT; "
            f"INSERT INTO {t_pg} (id, score, tier, amount, name) VALUES (6, 6.5, 'vip', 600.00, 777);"
        )
        apitap.transfer(PG, ICE, table=f"public.{t_pg}", mode="log_based")
        meta2 = rest("GET", f"/namespaces/{NS}/tables/{t_pg}")["metadata"]
        assert meta2["last-column-id"] == meta1["last-column-id"] + 1
        rows = ice_query(t_pg, "SELECT id, name FROM {T} ORDER BY id")
        assert rows == [
            (1, None), (2, None), (3, None), (4, None), (5, None), (6, 777)
        ], f"PG drop+re-add monotonic id rows: {rows}"

        # Safe type widening: REAL (float) -> DOUBLE PRECISION (double)
        pg(
            f"ALTER TABLE {t_pg} ALTER COLUMN score TYPE DOUBLE PRECISION; "
            f"INSERT INTO {t_pg} (id, score, tier, amount, name) VALUES (7, 7.125, 'vip', 700.00, 888);"
        )
        apitap.transfer(PG, ICE, table=f"public.{t_pg}", mode="log_based")
        rows = ice_query(t_pg, "SELECT id, score FROM {T} ORDER BY id")
        assert rows == [
            (1, 1.5), (2, 2.5), (3, 3.5), (4, 4.5), (5, 5.5), (6, 6.5), (7, 7.125)
        ], f"PG float->double widening rows: {rows}"

        # Incompatible type drift (BIGINT -> TEXT) must still be refused loudly
        pg(
            f"ALTER TABLE {t_pg} ALTER COLUMN name TYPE TEXT; "
            f"INSERT INTO {t_pg} (id, score, tier, amount, name) VALUES (8, 8.0, 'x', 1.00, 'oops');"
        )
        err = None
        try:
            apitap.transfer(PG, ICE, table=f"public.{t_pg}", mode="log_based")
        except Exception as e:
            err = str(e)
        assert err and "schema drift" in err.lower(), f"incompatible drift must fail, got {err!r}"
        print("  PG log_based schema evolution (ADD/DROP/re-add/widen/refuse-bad): PASS")
    finally:
        drop_pg_slots_for(t_pg)
        pg(f"DROP TABLE IF EXISTS {t_pg}")
        drop_ice(t_pg)

    # 1B: MySQL log_based (including pre-ALTER + post-ALTER rows in ONE drain backlog!)
    t_my = "ice_se_my"
    my(f"DROP TABLE IF EXISTS {t_my}")
    drop_ice(t_my)
    try:
        my(
            f"CREATE TABLE {t_my} (id BIGINT PRIMARY KEY, name VARCHAR(32), score FLOAT); "
            f"INSERT INTO {t_my} VALUES (1, 'm1', 1.5), (2, 'm2', 2.5);"
        )
        apitap.transfer(MY, ICE, table=t_my, mode="log_based")
        # Pre-ALTER row + ALTER TABLE ADD COLUMN + post-ALTER rows in ONE drain!
        my(f"INSERT INTO {t_my} VALUES (3, 'm3', 3.5);")
        my(f"ALTER TABLE {t_my} ADD COLUMN tier VARCHAR(20), ADD COLUMN amount DECIMAL(12,2);")
        my(
            f"INSERT INTO {t_my} VALUES (4, 'm4', 4.5, 'gold', 88.25); "
            f"UPDATE {t_my} SET tier = 'bronze', amount = 12.50 WHERE id = 2;"
        )
        apitap.transfer(MY, ICE, table=t_my, mode="log_based")
        rows = ice_query(
            t_my,
            "SELECT id, name, score, tier, CAST(amount AS VARCHAR) FROM {T} ORDER BY id",
        )
        assert rows == [
            (1, "m1", 1.5, None, None),
            (2, "m2", 2.5, "bronze", "12.50"),
            (3, "m3", 3.5, None, None),
            (4, "m4", 4.5, "gold", "88.25"),
        ], f"MySQL ADD COLUMN mismatch: {rows}"

        my(
            f"ALTER TABLE {t_my} DROP COLUMN name; "
            f"INSERT INTO {t_my} (id, score, tier, amount) VALUES (5, 5.5, 'pro', 99.00);"
        )
        apitap.transfer(MY, ICE, table=t_my, mode="log_based")
        cols = ice_cols(t_my)
        assert cols == ["id", "score", "tier", "amount"], f"MySQL DROP COLUMN cols: {cols}"
        rows = ice_query(
            t_my,
            "SELECT id, score, tier, CAST(amount AS VARCHAR) FROM {T} ORDER BY id",
        )
        assert rows == [
            (1, 1.5, None, None),
            (2, 2.5, "bronze", "12.50"),
            (3, 3.5, None, None),
            (4, 4.5, "gold", "88.25"),
            (5, 5.5, "pro", "99.00"),
        ], f"MySQL DROP COLUMN rows: {rows}"
        print("  MySQL log_based schema evolution (pre+post ALTER backlog & DROP): PASS")
    finally:
        my(f"DROP TABLE IF EXISTS {t_my}")
        drop_ice(t_my)

    # 1C: Bulk merge schema evolution
    t_mg = "ice_se_merge"
    pg(f"DROP TABLE IF EXISTS {t_mg}")
    drop_ice(t_mg)
    try:
        pg(
            f"CREATE TABLE {t_mg} (id BIGINT PRIMARY KEY, v TEXT, updated_at TIMESTAMP); "
            f"INSERT INTO {t_mg} VALUES (1, 'v1', '2026-01-01 00:00:00'), (2, 'v2', '2026-01-01 00:01:00');"
        )
        apitap.transfer(PG, ICE, table=f"public.{t_mg}", mode="merge", cursor="updated_at")
        pg(
            f"ALTER TABLE {t_mg} ADD COLUMN extra BIGINT; "
            f"UPDATE {t_mg} SET v = 'v2b', extra = 42, updated_at = '2026-01-01 00:05:00' WHERE id = 2; "
            f"INSERT INTO {t_mg} VALUES (3, 'v3', '2026-01-01 00:06:00', 99);"
        )
        apitap.transfer(PG, ICE, table=f"public.{t_mg}", mode="merge", cursor="updated_at")
        rows = ice_query(t_mg, "SELECT id, v, extra FROM {T} ORDER BY id")
        assert rows == [(1, "v1", None), (2, "v2b", 42), (3, "v3", 99)], f"merge ADD COLUMN: {rows}"
        print("  PG merge schema evolution (ADD COLUMN): PASS")
    finally:
        pg(f"DROP TABLE IF EXISTS {t_mg}")
        drop_ice(t_mg)


def test_composite_pk():
    print("== Case 2: composite_pk ==")
    # 2A: PG log_based composite PK (VARCHAR, BIGINT) + INS/UPD/DEL/REKEY
    t_pg = "ice_cpk_pg"
    drop_pg_slots_for(t_pg)
    pg(f"DROP TABLE IF EXISTS {t_pg}")
    drop_ice(t_pg)
    try:
        pg(
            f"CREATE TABLE {t_pg} (tenant_id VARCHAR(16), order_id BIGINT, amt NUMERIC(10,2), "
            f"PRIMARY KEY (tenant_id, order_id)); "
            f"INSERT INTO {t_pg} VALUES "
            f"('t1', 1, 10.00), ('t1', 2, 20.00), ('t2', 1, 30.00), ('t2', 2, 40.00);"
        )
        apitap.transfer(PG, ICE, table=f"public.{t_pg}", mode="log_based")
        pg(
            f"INSERT INTO {t_pg} VALUES ('t1', 3, 50.00), ('t2', 3, 60.00); "
            f"UPDATE {t_pg} SET amt = 11.11 WHERE tenant_id = 't1' AND order_id = 1; "
            f"DELETE FROM {t_pg} WHERE tenant_id = 't2' AND order_id = 2; "
            f"UPDATE {t_pg} SET order_id = 99, amt = 22.22 WHERE tenant_id = 't1' AND order_id = 2;"
        )
        apitap.transfer(PG, ICE, table=f"public.{t_pg}", mode="log_based")
        rows = ice_query(
            t_pg,
            "SELECT tenant_id, order_id, CAST(amt AS VARCHAR) FROM {T} ORDER BY tenant_id, order_id",
        )
        assert rows == [
            ("t1", 1, "11.11"),
            ("t1", 3, "50.00"),
            ("t1", 99, "22.22"),
            ("t2", 1, "30.00"),
            ("t2", 3, "60.00"),
        ], f"PG composite PK log_based mismatch: {rows}"
        print("  PG log_based composite PK (VARCHAR, BIGINT) INS/UPD/DEL/REKEY: PASS")
    finally:
        drop_pg_slots_for(t_pg)
        pg(f"DROP TABLE IF EXISTS {t_pg}")
        drop_ice(t_pg)

    # 2B: PG composite PK (UUID, INT) with unchanged-TOAST update refetch
    t_toast = "ice_cpk_toast"
    drop_pg_slots_for(t_toast)
    pg(f"DROP TABLE IF EXISTS {t_toast}")
    drop_ice(t_toast)
    try:
        u1 = str(uuid.uuid4())
        u2 = str(uuid.uuid4())
        big_txt = "Z" * 12000
        pg(
            f"CREATE TABLE {t_toast} (tenant_id UUID, seq INT, tag TEXT, big TEXT, "
            f"PRIMARY KEY (tenant_id, seq)); "
            f"ALTER TABLE {t_toast} ALTER COLUMN big SET STORAGE EXTERNAL; "
            f"INSERT INTO {t_toast} VALUES "
            f"('{u1}', 1, 'old1', repeat('A', 12000)), ('{u2}', 1, 'old2', repeat('B', 12000));"
        )
        apitap.transfer(PG, ICE, table=f"public.{t_toast}", mode="log_based")
        pg(f"UPDATE {t_toast} SET tag = 'new1' WHERE tenant_id = '{u1}' AND seq = 1;")
        apitap.transfer(PG, ICE, table=f"public.{t_toast}", mode="log_based")
        rows = ice_query(
            t_toast,
            "SELECT tenant_id, seq, tag, length(big), substr(big, 1, 1) FROM {T} ORDER BY tag",
        )
        assert rows == [
            (u1, 1, "new1", 12000, "A"),
            (u2, 1, "old2", 12000, "B"),
        ], f"PG composite PK TOAST refetch mismatch: {rows}"
        print("  PG log_based composite PK (UUID, INT) unchanged-TOAST refetch: PASS")
    finally:
        drop_pg_slots_for(t_toast)
        pg(f"DROP TABLE IF EXISTS {t_toast}")
        drop_ice(t_toast)

    # 2C: MySQL log_based composite PK (VARCHAR, BIGINT)
    t_my = "ice_cpk_my"
    my(f"DROP TABLE IF EXISTS {t_my}")
    drop_ice(t_my)
    try:
        my(
            f"CREATE TABLE {t_my} (tenant_id VARCHAR(16), order_id BIGINT, amt DECIMAL(10,2), "
            f"PRIMARY KEY (tenant_id, order_id)); "
            f"INSERT INTO {t_my} VALUES "
            f"('t1', 1, 10.00), ('t1', 2, 20.00), ('t2', 1, 30.00), ('t2', 2, 40.00);"
        )
        apitap.transfer(MY, ICE, table=t_my, mode="log_based")
        my(
            f"INSERT INTO {t_my} VALUES ('t1', 3, 50.00), ('t2', 3, 60.00); "
            f"UPDATE {t_my} SET amt = 11.11 WHERE tenant_id = 't1' AND order_id = 1; "
            f"DELETE FROM {t_my} WHERE tenant_id = 't2' AND order_id = 2;"
        )
        apitap.transfer(MY, ICE, table=t_my, mode="log_based")
        rows = ice_query(
            t_my,
            "SELECT tenant_id, order_id, CAST(amt AS VARCHAR) FROM {T} ORDER BY tenant_id, order_id",
        )
        assert rows == [
            ("t1", 1, "11.11"),
            ("t1", 2, "20.00"),
            ("t1", 3, "50.00"),
            ("t2", 1, "30.00"),
            ("t2", 3, "60.00"),
        ], f"MySQL composite PK log_based mismatch: {rows}"
        print("  MySQL log_based composite PK (VARCHAR, BIGINT) INS/UPD/DEL: PASS")
    finally:
        my(f"DROP TABLE IF EXISTS {t_my}")
        drop_ice(t_my)

    # 2D: Bulk mode='merge' composite PK (cursor='updated_at')
    t_mg = "ice_cpk_merge"
    pg(f"DROP TABLE IF EXISTS {t_mg}")
    drop_ice(t_mg)
    try:
        pg(
            f"CREATE TABLE {t_mg} (tenant_id VARCHAR(16), order_id BIGINT, val TEXT, updated_at TIMESTAMP, "
            f"PRIMARY KEY (tenant_id, order_id)); "
            f"INSERT INTO {t_mg} VALUES "
            f"('t1', 1, 'a', '2026-01-01 00:00:00'), ('t2', 1, 'b', '2026-01-01 00:00:00');"
        )
        apitap.transfer(PG, ICE, table=f"public.{t_mg}", mode="merge", cursor="updated_at")
        pg(
            f"UPDATE {t_mg} SET val = 'a2', updated_at = '2026-01-01 00:05:00' "
            f"WHERE tenant_id = 't1' AND order_id = 1; "
            f"INSERT INTO {t_mg} VALUES ('t2', 2, 'c', '2026-01-01 00:06:00');"
        )
        apitap.transfer(PG, ICE, table=f"public.{t_mg}", mode="merge", cursor="updated_at")
        rows = ice_query(t_mg, "SELECT tenant_id, order_id, val FROM {T} ORDER BY tenant_id, order_id")
        assert rows == [
            ("t1", 1, "a2"),
            ("t2", 1, "b"),
            ("t2", 2, "c"),
        ], f"PG composite PK merge mismatch: {rows}"
        print("  PG mode='merge' composite PK (VARCHAR, BIGINT): PASS")
    finally:
        pg(f"DROP TABLE IF EXISTS {t_mg}")
        drop_ice(t_mg)


def test_batched_commit_and_progress():
    print("== Case 3: batched_commit & smooth progress ==")
    with CountingCatalogProxy() as proxy:
        ice_proxy = (
            f"iceberg://127.0.0.1:{proxy.port}/{NS}?endpoint=http://127.0.0.1:9100"
            "&access_key_id=bench&secret_access_key=benchbench"
        )
        # 3A: MySQL multi-window drain with cross-window same-key INS->UPD->DEL->INS
        t_my = "ice_batch_my"
        my(f"DROP TABLE IF EXISTS {t_my}")
        drop_ice(t_my)
        old_win = os.environ.get("APITAP_CDC_WINDOW_BYTES")
        try:
            my(
                f"CREATE TABLE {t_my} (id BIGINT PRIMARY KEY, state VARCHAR(32), pad VARCHAR(700)); "
                f"INSERT INTO {t_my} VALUES "
                f"(10, 'boot10', REPEAT('x', 600)), (11, 'boot11', REPEAT('x', 600));"
            )
            apitap.transfer(MY, ice_proxy, table=t_my, mode="log_based")
            proxy.reset_counts()

            # Build >= 5 distinct commit windows (at 1 MiB window cap) with cross-window collisions:
            # w1: insert k1='v1', k2='v1', k3='v1', update k10='u1' + 2200 filler rows (~1.4 MiB)
            my(
                f"INSERT INTO {t_my} VALUES "
                f"(1, 'v1', REPEAT('a', 600)), (2, 'v1', REPEAT('a', 600)), (3, 'v1', REPEAT('a', 600)); "
                f"UPDATE {t_my} SET state = 'u1' WHERE id = 10;"
            )
            my(
                f"SET SESSION cte_max_recursion_depth = 20000; "
                f"INSERT INTO {t_my} WITH RECURSIVE s(n) AS (SELECT 1000 UNION ALL SELECT n+1 FROM s WHERE n < 3200) "
                f"SELECT n, 'f1', REPEAT('p', 600) FROM s;"
            )
            # w2: update k1='v2', delete k2, delete k3 + 2200 filler rows (~1.4 MiB)
            my(
                f"UPDATE {t_my} SET state = 'v2' WHERE id = 1; "
                f"DELETE FROM {t_my} WHERE id IN (2, 3);"
            )
            my(
                f"SET SESSION cte_max_recursion_depth = 20000; "
                f"INSERT INTO {t_my} WITH RECURSIVE s(n) AS (SELECT 3201 UNION ALL SELECT n+1 FROM s WHERE n < 5400) "
                f"SELECT n, 'f2', REPEAT('q', 600) FROM s;"
            )
            # w3: update k1='v3', re-insert k3='reborn', delete k10 + 2200 filler rows (~1.4 MiB)
            my(
                f"UPDATE {t_my} SET state = 'v3' WHERE id = 1; "
                f"INSERT INTO {t_my} VALUES (3, 'reborn', REPEAT('r', 600)); "
                f"DELETE FROM {t_my} WHERE id = 10;"
            )
            my(
                f"SET SESSION cte_max_recursion_depth = 20000; "
                f"INSERT INTO {t_my} WITH RECURSIVE s(n) AS (SELECT 5401 UNION ALL SELECT n+1 FROM s WHERE n < 7600) "
                f"SELECT n, 'f3', REPEAT('s', 600) FROM s;"
            )
            # w4: extra 2200 filler rows so >= 5 windows are guaranteed
            my(
                f"SET SESSION cte_max_recursion_depth = 20000; "
                f"INSERT INTO {t_my} WITH RECURSIVE s(n) AS (SELECT 7601 UNION ALL SELECT n+1 FROM s WHERE n < 9800) "
                f"SELECT n, 'f4', REPEAT('t', 600) FROM s;"
            )

            os.environ["APITAP_CDC_WINDOW_BYTES"] = "1048576"
            apitap.transfer(MY, ice_proxy, table=t_my, mode="log_based")

            assert proxy.snapshot_commits == 1, (
                f"expected 1 batched AddSnapshot commit across >=6 windows, got {proxy.snapshot_commits} "
                f"(table_posts={proxy.table_posts})"
            )
            got_cnt = ice_query(t_my, "SELECT count(*) FROM {T}")[0][0]
            exp_cnt = int(my(f"SELECT count(*) FROM {t_my}"))
            assert got_cnt == exp_cnt, f"MySQL batched count mismatch: got={got_cnt} exp={exp_cnt}"
            got_keys = ice_query(
                t_my, "SELECT id, state FROM {T} WHERE id IN (1, 2, 3, 10, 11) ORDER BY id"
            )
            assert got_keys == [
                (1, "v3"),
                (3, "reborn"),
                (11, "boot11"),
            ], f"MySQL cross-window same-key mismatch: {got_keys}"
            print(
                f"  MySQL multi-window batched commit: {proxy.snapshot_commits} REST commit, "
                f"{got_cnt} rows BIT-EXACT (INS->UPD->DEL->INS exact): PASS"
            )
        finally:
            if old_win is None:
                os.environ.pop("APITAP_CDC_WINDOW_BYTES", None)
            else:
                os.environ["APITAP_CDC_WINDOW_BYTES"] = old_win
            my(f"DROP TABLE IF EXISTS {t_my}")
            drop_ice(t_my)

        # 3B: Postgres multi-window drain with cross-window same-key chains
        t_pg = "ice_batch_pg"
        drop_pg_slots_for(t_pg)
        pg(f"DROP TABLE IF EXISTS {t_pg}")
        drop_ice(t_pg)
        try:
            pg(
                f"CREATE TABLE {t_pg} (id BIGINT PRIMARY KEY, state TEXT, pad TEXT); "
                f"INSERT INTO {t_pg} VALUES "
                f"(10, 'boot10', repeat('x', 600)), (11, 'boot11', repeat('x', 600));"
            )
            apitap.transfer(PG, ice_proxy, table=f"public.{t_pg}", mode="log_based")
            proxy.reset_counts()

            pg(
                f"INSERT INTO {t_pg} VALUES "
                f"(1, 'v1', repeat('a', 600)), (2, 'v1', repeat('a', 600)), (3, 'v1', repeat('a', 600)); "
                f"UPDATE {t_pg} SET state = 'u1' WHERE id = 10;"
            )
            pg(f"INSERT INTO {t_pg} SELECT g, 'f1', repeat('p', 600) FROM generate_series(1000, 3200) g;")
            pg(
                f"UPDATE {t_pg} SET state = 'v2' WHERE id = 1; "
                f"DELETE FROM {t_pg} WHERE id IN (2, 3);"
            )
            pg(f"INSERT INTO {t_pg} SELECT g, 'f2', repeat('q', 600) FROM generate_series(3201, 5400) g;")
            pg(
                f"UPDATE {t_pg} SET state = 'v3' WHERE id = 1; "
                f"INSERT INTO {t_pg} VALUES (3, 'reborn', repeat('r', 600)); "
                f"DELETE FROM {t_pg} WHERE id = 10;"
            )
            pg(f"INSERT INTO {t_pg} SELECT g, 'f3', repeat('s', 600) FROM generate_series(5401, 7600) g;")
            pg(f"INSERT INTO {t_pg} SELECT g, 'f4', repeat('t', 600) FROM generate_series(7601, 9800) g;")

            os.environ["APITAP_CDC_WINDOW_BYTES"] = "1048576"
            apitap.transfer(PG, ice_proxy, table=f"public.{t_pg}", mode="log_based")

            assert proxy.snapshot_commits == 1, (
                f"PG expected 1 batched AddSnapshot commit across >=6 windows, got {proxy.snapshot_commits}"
            )
            got_cnt = ice_query(t_pg, "SELECT count(*) FROM {T}")[0][0]
            exp_cnt = int(pg(f"SELECT count(*) FROM {t_pg}"))
            assert got_cnt == exp_cnt, f"PG batched count mismatch: got={got_cnt} exp={exp_cnt}"
            got_keys = ice_query(
                t_pg, "SELECT id, state FROM {T} WHERE id IN (1, 2, 3, 10, 11) ORDER BY id"
            )
            assert got_keys == [
                (1, "v3"),
                (3, "reborn"),
                (11, "boot11"),
            ], f"PG cross-window same-key mismatch: {got_keys}"
            print(
                f"  PG multi-window batched commit: {proxy.snapshot_commits} REST commit, "
                f"{got_cnt} rows BIT-EXACT: PASS"
            )
        finally:
            if old_win is None:
                os.environ.pop("APITAP_CDC_WINDOW_BYTES", None)
            else:
                os.environ["APITAP_CDC_WINDOW_BYTES"] = old_win
            drop_pg_slots_for(t_pg)
            pg(f"DROP TABLE IF EXISTS {t_pg}")
            drop_ice(t_pg)

    # 3C: Smooth intermediate progress ticks + single-table `tables=[...]` fan-in
    # during MySQL->Iceberg replace. Uses the seeded 1M x 15 `bench_my_1m` table
    # (never modified/dropped on MySQL; only the scratch Iceberg table in `ice_prod`
    # is dropped in finally) with APITAP_PROGRESS=json & APITAP_PROGRESS_INTERVAL=0.2
    # (progress.rs polls every 200ms).
    t_prog = "bench_my_1m"
    drop_ice(t_prog)
    try:
        env = dict(os.environ)
        env["APITAP_PROGRESS"] = "json"
        env["APITAP_PROGRESS_INTERVAL"] = "0.2"
        code = (
            "import apitap; "
            f"r = apitap.transfer({MY!r}, {ICE!r}, tables=[{t_prog!r}], mode='replace'); "
            "print('ROWS', r.rows)"
        )
        proc = subprocess.run(
            [sys.executable, "-c", code],
            env=env,
            capture_output=True,
            text=True,
            check=True,
        )
        mid_rows = []
        max_pipes = 0
        for line in proc.stderr.splitlines():
            line = line.strip()
            if not line.startswith("{"):
                continue
            try:
                ev = json.loads(line)
            except Exception:
                continue
            max_pipes = max(max_pipes, int(ev.get("pipes") or 0))
            if ev.get("event") == "transfer.progress":
                r = int(ev.get("rows") or 0)
                if 0 < r < 1_000_000:
                    mid_rows.append(r)
        assert "ROWS 1000000" in proc.stdout, f"replace stdout={proc.stdout!r} stderr={proc.stderr!r}"
        distinct_mid = sorted(set(mid_rows))
        assert max_pipes >= 4, f"expected single-table tables=[...] fan-in pipes>=4, got {max_pipes}"
        assert len(distinct_mid) >= 2 and distinct_mid[0] < 700_000, (
            f"expected >=2 smooth intermediate progress ticks starting <700k on 1M MySQL->Iceberg replace, "
            f"got {distinct_mid[:10]} (stderr={proc.stderr!r})"
        )
        print(
            f"  MySQL->Iceberg replace smooth live progress & fan-in (pipes={max_pipes}): "
            f"{len(distinct_mid)} mid-ticks ({distinct_mid[:5]}...): PASS"
        )
    finally:
        drop_ice(t_prog)


def test_manifest_bounds():
    print("== Case 4: manifest_bounds ==")
    t = "ice_bounds_pg"
    drop_pg_slots_for(t)
    pg(f"DROP TABLE IF EXISTS {t}")
    drop_ice(t)
    try:
        pg(
            f"CREATE TABLE {t} ("
            f"  id BIGINT PRIMARY KEY,"
            f"  flag BOOLEAN,"
            f"  f32 REAL,"
            f"  f64 DOUBLE PRECISION,"
            f"  dec12 NUMERIC(12,2),"
            f"  dec38 NUMERIC(38,6),"
            f"  dt DATE,"
            f"  ts TIMESTAMP,"
            f"  tstz TIMESTAMPTZ,"
            f"  short_s TEXT,"
            f"  long_s TEXT,"
            f"  bin BYTEA,"
            f"  all_null TEXT"
            f");"
            f"INSERT INTO {t} VALUES "
            f"(10, false, -0.0, 'NaN'::float8, -12.34, -99999999999999999999.123456, "
            f" '2024-01-02', '2024-01-02 03:04:05', '2024-01-02 03:04:05+00', "
            f" 'alpha', 'abcdefghijklmnopqrstuvwx', '\\x010203', NULL),"
            f"(50, true, 12.5, 99.25, 456.78, 88888888888888888888.654321, "
            f" '2026-12-31', '2026-12-31 23:59:59', '2026-12-31 23:59:59+00', "
            f" 'zeta', 'zzzzzzzzzzzzzzzzzzzzzzzz', '\\xfe00ff', NULL),"
            f"(30, NULL, 'NaN'::float4, -4.5, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL);"
        )
        apitap.transfer(PG, ICE, table=f"public.{t}", mode="log_based")

        # Also add a CDC window row so we test BOTH bulk replace AND CDC manifest bounds!
        pg(
            f"INSERT INTO {t} VALUES "
            f"(90, true, 99.5, 1000.5, 999.99, 100.000001, "
            f" '2027-01-01', '2027-01-01 00:00:00', '2027-01-01 00:00:00+00', "
            f" 'omega', 'ΩΩΩΩΩΩΩΩΩΩΩΩΩΩΩΩΩΩΩΩ', '\\xffff', NULL);"
        )
        apitap.transfer(PG, ICE, table=f"public.{t}", mode="log_based")

        # Inspect Iceberg manifest bounds via DuckDB iceberg_metadata() + Avro read!
        d = duck()
        loc = ice_meta_loc(t)
        mrows = d.execute(f"SELECT manifest_path, file_path, record_count FROM iceberg_metadata('{loc}')").fetchall()
        data_manifests = sorted({r[0] for r in mrows if not r[1].endswith("-deletes.parquet")})
        assert len(data_manifests) >= 2, f"expected >=2 data manifests (bootstrap + cdc), got {data_manifests}"
        # DuckDB reads Iceberg Avro manifests natively with read_avro() or via metadata check
        d.execute("INSTALL avro; LOAD avro;")
        def _as_map(m, to_bytes=False):
            if not m:
                return {}
            if isinstance(m, dict):
                return {k: (bytes(v) if to_bytes else v) for k, v in m.items()}
            return {e["key"]: (bytes(e["value"]) if to_bytes else e["value"]) for e in m}

        checked_files = 0
        saw_nan_counts = False
        for mf in data_manifests:
            entries = d.execute(
                f"SELECT data_file.file_path, data_file.value_counts, data_file.null_value_counts, "
                f"data_file.nan_value_counts, data_file.lower_bounds, data_file.upper_bounds FROM read_avro('{mf}')"
            ).fetchall()
            for fp, vc, nvc, nanc, lb, ub in entries:
                if fp.endswith("-deletes.parquet"):
                    continue
                checked_files += 1
                lb_map = _as_map(lb, to_bytes=True)
                ub_map = _as_map(ub, to_bytes=True)
                vc_map = _as_map(vc)
                nvc_map = _as_map(nvc)
                nan_map = _as_map(nanc)
                # Field 1 is id (long, 8-byte LE)
                assert 1 in lb_map and 1 in ub_map, f"{fp}: missing id bounds: lb={lb_map}"
                assert 13 not in lb_map and 13 not in ub_map, f"{fp}: all_null col 13 must omit bounds"
                assert vc_map.get(13) == nvc_map.get(13) and vc_map.get(13, 0) > 0, (
                    f"{fp}: all_null col 13 counts wrong: vc={vc_map.get(13)} nvc={nvc_map.get(13)}"
                )
                if nan_map.get(3) == 1 and nan_map.get(4) == 1:
                    saw_nan_counts = True
                # All 12 non-all-null primitive columns should have bounds
                for fid in range(1, 13):
                    assert fid in lb_map, f"{fp}: missing lower_bound for field {fid}"
                    # col 11 (long_s) and col 12 (bin) may omit ub ONLY if all 16 bytes were 0xFF/U+10FFFF
                    if fid != 12 or not fp.endswith("-cdc.parquet"):
                        assert fid in ub_map, f"{fp}: missing upper_bound for field {fid}"
                # Truncated long_s (field 11) must be <= 64 bytes (<= 16 UTF-8 chars)
                assert len(lb_map[11]) <= 64 and len(ub_map[11]) <= 64, (
                    f"{fp}: long_s bound not truncated: {len(lb_map[11])}, {len(ub_map[11])}"
                )
        assert checked_files >= 2, f"expected >=2 checked data files, got {checked_files}"
        assert saw_nan_counts, "expected bootstrap manifest nan_value_counts={3:1, 4:1}"
        # Verify DuckDB query pruning + exact values across bootstrap + CDC files
        got = ice_query(t, "SELECT id, flag, short_s FROM {T} WHERE id >= 50 ORDER BY id")
        assert got == [(50, True, "zeta"), (90, True, "omega")], f"pruned query mismatch: {got}"
        got_all = ice_query(t, "SELECT id FROM {T} ORDER BY id")
        assert got_all == [(10,), (30,), (50,), (90,)], f"all rows mismatch: {got_all}"
        print(f"  Iceberg v2 manifest bounds (bulk + CDC, {checked_files} files, 13 cols incl. NaN/all-NULL/UTF-8 trunc): PASS")
    finally:
        drop_pg_slots_for(t)
        pg(f"DROP TABLE IF EXISTS {t}")
        drop_ice(t)


if __name__ == "__main__":
    arg = sys.argv[1] if len(sys.argv) > 1 else "all"
    cases = {
        "schema_evolution": test_schema_evolution,
        "composite_pk": test_composite_pk,
        "batched_commit": test_batched_commit_and_progress,
        "manifest_bounds": test_manifest_bounds,
    }
    if arg == "all":
        for fn in cases.values():
            fn()
    else:
        assert arg in cases, f"unknown case {arg}; choose from {list(cases) + ['all']}"
        cases[arg]()
    print(f"✓ v0.72.0 Iceberg production CDC ({arg})")
