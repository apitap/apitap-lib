"""A refused or conflicted Iceberg commit attempt leaves no metadata objects behind.

Each commit attempt PUTs its own manifest(s) and manifest list before the
catalog POST. An attempt the catalog refused (400) or rejected on its
requirements (409, the run then retried and landed) left those objects in the
table's metadata/ directory, referenced by nothing, forever (round I, QA D7).
Since round I an attempt known not to have landed deletes its own objects;
an Unknown answer (5xx, lost reply) still never deletes anything.

Fault injection: a proxy in front of the REST catalog.
1. 409 on the second run's FIRST commit POST (not forwarded): the run retries,
   lands, and the table's metadata/ gains exactly the landed attempt's
   objects (one manifest + one manifest list), not the refused attempt's.
2. 400 on every commit POST of a third run: the run fails, the table keeps
   its rows, and metadata/ gains no avro object.
"""
import json
import socket
import subprocess
import sys
import threading
import urllib.request

MY = "mysql://root:bench@127.0.0.1:3307/bench"
NS = "cdc_e2e"
CAT, S3 = 8181, 9100
T = "ice_commit_orphans"


def sh(a, **k):
    return subprocess.run(a, capture_output=True, text=True, **k)


def my(sql):
    o = sh(["docker", "exec", "-i", "apitap-bench-my", "mysql", "-uroot", "-pbench", "-N", "bench", "-e", sql])
    if o.returncode:
        raise RuntimeError(o.stderr)
    return o.stdout.strip()


def read_request(c):
    """One HTTP request (head + Content-Length body) off a client socket."""
    buf = b""
    while b"\r\n\r\n" not in buf:
        b = c.recv(65536)
        if not b:
            return None
        buf += b
    head, _, body = buf.partition(b"\r\n\r\n")
    n = 0
    for line in head.split(b"\r\n")[1:]:
        k, _, v = line.partition(b":")
        if k.strip().lower() == b"content-length":
            n = int(v.strip())
    while len(body) < n:
        b = c.recv(65536)
        if not b:
            break
        body += b
    return head + b"\r\n\r\n" + body


def relay_one(raw, port):
    """Send one request upstream on a fresh connection; return the raw answer."""
    up = socket.create_connection(("127.0.0.1", port))
    up.sendall(raw)
    out = b""
    while True:
        b = up.recv(65536)
        if not b:
            break
        out += b
    up.close()
    return out


def answer(c, status, text):
    body = text.encode()
    c.sendall(f"HTTP/1.1 {status}\r\nContent-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode() + body)


class Proxy:
    """One request per connection (Connection: close forced upstream)."""

    def __init__(self, port, decide):
        self.port_up, self.decide = port, decide
        self.srv = socket.create_server(("127.0.0.1", 0))
        self.port = self.srv.getsockname()[1]
        threading.Thread(target=self.accept, daemon=True).start()

    def accept(self):
        while True:
            try:
                c, _ = self.srv.accept()
            except OSError:
                return
            threading.Thread(target=self.serve, args=(c,), daemon=True).start()

    def serve(self, c):
        try:
            while True:
                raw = read_request(c)
                if raw is None:
                    break
                raw = raw.replace(b"\r\nConnection: keep-alive", b"\r\nConnection: close")
                if b"\r\nconnection:" not in raw.split(b"\r\n\r\n")[0].lower():
                    raw = raw.replace(b"\r\n\r\n", b"\r\nConnection: close\r\n\r\n", 1)
                if self.decide(c, raw):
                    break
                c.sendall(relay_one(raw, self.port_up))
                break
        except OSError:
            pass
        finally:
            c.close()


def drop_ice():
    req = urllib.request.Request(
        f"http://127.0.0.1:{CAT}/v1/namespaces/{NS}/tables/{T}?purgeRequested=true", method="DELETE")
    try:
        urllib.request.urlopen(req)
    except Exception:
        pass


def scan():
    import duckdb
    d = duckdb.connect()
    d.execute("INSTALL iceberg; LOAD iceberg;")
    d.execute("SET s3_endpoint='127.0.0.1:9100'; SET s3_use_ssl=false; SET s3_url_style='path'; "
              "SET s3_access_key_id='bench'; SET s3_secret_access_key='benchbench'; SET s3_region='us-east-1';")
    with urllib.request.urlopen(f"http://127.0.0.1:{CAT}/v1/namespaces/{NS}/tables/{T}") as r:
        loc = json.load(r)["metadata-location"]
    return d.execute(f"SELECT count(*), sum(id) FROM iceberg_scan('{loc}')").fetchone()


def run(cat, s3):
    ice = (f"iceberg://127.0.0.1:{cat}/{NS}?endpoint=http://127.0.0.1:{s3}"
           "&access_key_id=bench&secret_access_key=benchbench")
    code = (f"import apitap\nr = apitap.transfer({MY!r}, {ice!r}, table={T!r}, mode='append', cursor='id')\n"
            "print('ROWS', r.rows)\n")
    return sh([sys.executable, "-c", code], timeout=300)




class Fault:
    def __init__(self):
        self.mode = None  # "409-once" | "400"
        self.sent = 0

    def catalog(self, c, raw):
        line = raw.split(b"\r\n", 1)[0]
        if self.mode and line.startswith(b"POST") and f"/tables/{T}".encode() in line \
                and not line.split(b" ")[1].endswith(b"/metrics"):
            if self.mode == "409-once" and self.sent >= 1:
                return False
            self.sent += 1
            status = "409 Conflict" if self.mode == "409-once" else "400 Bad Request"
            answer(c, status, json.dumps({"error": {"message": "injected", "type": "X", "code": int(status[:3])}}))
            return True
        return False


def avro_objects():
    """Every .avro object under the table's metadata/ directory."""
    from pyarrow import fs as pafs
    with urllib.request.urlopen(f"http://127.0.0.1:{CAT}/v1/namespaces/{NS}/tables/{T}") as r:
        loc = json.load(r)["metadata"]["location"]
    s3 = pafs.S3FileSystem(access_key="bench", secret_key="benchbench", endpoint_override=f"127.0.0.1:{S3}",
                           scheme="http", region="us-east-1")
    infos = s3.get_file_info(pafs.FileSelector(loc.split("s3://", 1)[1] + "/metadata", recursive=True))
    return {i.path for i in infos if i.type == pafs.FileType.File and i.path.endswith(".avro")}


def main():
    drop_ice()
    my(f"DROP TABLE IF EXISTS {T}")
    my(f"CREATE TABLE {T} (id int PRIMARY KEY, v text)")
    my(f"INSERT INTO {T} VALUES " + ",".join(f"({i}, 'a')" for i in range(1, 101)))
    f = Fault()
    cat = Proxy(CAT, f.catalog)
    try:
        r = run(cat.port, S3)
        assert r.returncode == 0, r.stderr[-800:]
        assert scan() == (100, sum(range(1, 101))), "(rig) the first run commits 100 rows"

        before = avro_objects()
        my(f"INSERT INTO {T} VALUES " + ",".join(f"({i}, 'b')" for i in range(101, 151)))
        f.mode, f.sent = "409-once", 0
        r = run(cat.port, S3)
        f.mode = None
        assert f.sent == 1, "(rig) the first commit POST must have been answered 409"
        assert r.returncode == 0, f"(rig) the retry must land: {r.stderr[-600:]}"
        assert scan() == (150, sum(range(1, 151))), "(rig) the retried commit lands 150 rows"
        new = avro_objects() - before
        assert len(new) == 2, f"a 409-refused attempt left its objects: {len(new)} new avro objects, want 2: {sorted(new)}"
        print("  409 then retry: only the landed attempt's manifest + manifest list remain")

        before = avro_objects()
        my(f"INSERT INTO {T} VALUES " + ",".join(f"({i}, 'c')" for i in range(151, 161)))
        f.mode, f.sent = "400", 0
        r = run(cat.port, S3)
        f.mode = None
        assert f.sent >= 1 and r.returncode != 0, "(rig) a 400 commit must fail the run"
        assert scan() == (150, sum(range(1, 151))), "a refused commit changed the table"
        new = avro_objects() - before
        assert not new, f"a 400-refused attempt left {len(new)} avro objects: {sorted(new)}"
        print("  400: the run fails and leaves no metadata object")
    finally:
        drop_ice()
        my(f"DROP TABLE IF EXISTS {T}")
    print("✓ a refused or conflicted Iceberg commit attempt leaves no metadata objects behind")


if __name__ == "__main__":
    main()
