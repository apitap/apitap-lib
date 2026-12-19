"""End-to-end verification of Cloud Apache Iceberg REST catalogs from Python.

Exercises the built `apitap` wheel across all three cloud catalog paths and all
four transfer modes (`replace`, `append`, `merge`, `log_based` CDC from both
Postgres and MySQL):

1. AWS S3 Tables (`auth=sigv4`, `signing_name=s3tables`, double-encoded ARN
   `CanonicalURI`, `X-Iceberg-Access-Delegation: vended-credentials`):
   - Cryptographic SigV4 gateway in front of REAL `apache/iceberg-rest-fixture`
     (`:8181`) + REAL `MinIO` (`:9100`).
   - `apitap` receives ONLY catalog credentials (`CAT_ONLY_AKID`/`SECRET`/`TOKEN`)
     and NO MinIO endpoint or storage keys; the gateway verifies SigV4 HMAC-SHA256
     + ARN double-encoding (`%253A` / `%252F`) and vends real MinIO credentials
     via `storage-credentials` / `config`.
   - Verifies negative 403 refusal on wrong secret, plus exactness via DuckDB
     `iceberg_scan` across Postgres `replace`, `append` (+ idle), `merge`
     (+ idle), Postgres `log_based` CDC, and MySQL `log_based` CDC (both
     `mysnap` default and `APITAP_MY_SNAP_CDC=0` general binlog + `TRUNCATE`).

2. AWS Glue Iceberg REST (`auth=sigv4`, `signing_name=glue`,
   `signing_region=eu-west-1`, `X-Iceberg-Access-Delegation: vended-credentials`):
   - Same real `apache/iceberg-rest-fixture` + real `MinIO` backend, verified
     exact via DuckDB `iceberg_scan` across Postgres `replace`/`merge` and
     MySQL `log_based` CDC.

3. GCP BigLake Iceberg REST (`gs://` storage + real RSA-2048 Service Account
   JWT OAuth2 exchange + `x-goog-user-project` + multi-level namespace
   `org/analytics` + vended `gcs.oauth2.token` + `256 KiB`-aligned GCS
   resumable uploads + `Range` GET):
   - Ephemeral 2048-bit RSA Service Account JSON pointing `token_uri` at a
     local OAuth2 server that cryptographically verifies the RS256 JWT
     signature and `cloud-platform` scope.
   - Local BigLake REST v2 + GCS JSON API v1 server backed by a temp directory.
   - Verifies static bearer token mode + 401 refusal on wrong token, multi-MiB
     `256 KiB`-aligned resumable GCS chunks on `replace`, `append` (+ idle),
     `merge` (+ GCS `Range` GET footer + equality deletes + idle), Postgres
     `log_based` CDC, and MySQL `log_based` CDC (`mysnap` + general binlog +
     `TRUNCATE`) over `gs://`.
   - Reads the committed Iceberg v2 `metadata.json` -> Avro `manifest-list` ->
     Avro manifests -> Parquet data & equality-delete files via DuckDB
     (`read_avro` + `read_parquet`) and asserts exact row equality.

CLI modes:
  default               Run full E2E matrix (exits 0 on ALL PASS).
  --red-probe           Probe all 3 cloud URLs to verify unpatched wheels fail RED.
  --serve-gateways FILE Serve AWS S3 Tables & Glue SigV4 gateways until SIGTERM,
                        writing JSON ports/URLs to FILE for capped Docker runs.
"""
import base64
import hashlib
import hmac
import http.server
import json
import os
import signal
import socketserver
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid

import apitap
import duckdb
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa

PG_URL = "postgres://postgres:bench@127.0.0.1:5544/apitap_bench_src"
MY_URL = "mysql://root:bench@127.0.0.1:3307/bench"
ICECAT_UPSTREAM = "http://127.0.0.1:8181"
MINIO_ENDPOINT = "http://127.0.0.1:9100"
MINIO_AKID = "bench"
MINIO_SECRET = "benchbench"

CAT_AKID = "CAT_ONLY_AKID"
CAT_SECRET = "CAT_ONLY_SECRET_KEY_VALUE"
CAT_TOKEN = "CAT_ONLY_SESSION_TOKEN"

GCS_ALIGN = 256 * 1024


# ── DB helpers ──────────────────────────────────────────────────────────

def pg(sql):
    r = subprocess.run(
        ["docker", "exec", "-i", "apitap-bench-pg-src", "psql", "-U", "postgres",
         "-d", "apitap_bench_src", "-v", "ON_ERROR_STOP=1", "-Atq"],
        input=sql, capture_output=True, text=True,
    )
    if r.returncode:
        raise RuntimeError(f"psql failed:\n{r.stderr}\nSQL:\n{sql}")
    return r.stdout.strip()


def pg_drop_slots_for(table):
    pg(f"""
DO $$ DECLARE r record; BEGIN
  FOR r IN SELECT slot_name FROM pg_replication_slots WHERE slot_name LIKE 'apitap_%' LOOP
    BEGIN PERFORM pg_drop_replication_slot(r.slot_name); EXCEPTION WHEN OTHERS THEN NULL; END;
  END LOOP;
  FOR r IN SELECT pubname FROM pg_publication WHERE pubname LIKE 'apitap_%' LOOP
    BEGIN EXECUTE format('DROP PUBLICATION IF EXISTS %I', r.pubname); EXCEPTION WHEN OTHERS THEN NULL; END;
  END LOOP;
END $$;
DROP TABLE IF EXISTS public.{table};
""")


def my(sql):
    r = subprocess.run(
        ["docker", "exec", "-i", "apitap-bench-my", "mysql", "-uroot", "-pbench",
         "-N", "-B", "bench"],
        input=sql, capture_output=True, text=True,
    )
    if r.returncode:
        raise RuntimeError(f"mysql failed:\n{r.stderr}\nSQL:\n{sql}")
    return r.stdout.strip()


def icecat_drop(ns, table):
    url = f"{ICECAT_UPSTREAM}/v1/namespaces/{urllib.parse.quote(ns, safe='')}/tables/{urllib.parse.quote(table, safe='')}?purgeRequested=true"
    try:
        urllib.request.urlopen(urllib.request.Request(url, method="DELETE"))
    except Exception:
        pass


def icecat_drop_ns(ns):
    url = f"{ICECAT_UPSTREAM}/v1/namespaces/{urllib.parse.quote(ns, safe='')}"
    try:
        urllib.request.urlopen(urllib.request.Request(url, method="DELETE"))
    except Exception:
        pass


def duck_s3_scan(ns, table, sql_expr):
    url = f"{ICECAT_UPSTREAM}/v1/namespaces/{urllib.parse.quote(ns, safe='')}/tables/{urllib.parse.quote(table, safe='')}"
    with urllib.request.urlopen(url) as r:
        loc = json.load(r)["metadata-location"]
    d = duckdb.connect()
    d.execute("INSTALL iceberg; LOAD iceberg; SET threads=2; SET memory_limit='1GB';")
    d.execute(
        "SET s3_endpoint='127.0.0.1:9100'; SET s3_use_ssl=false; SET s3_url_style='path'; "
        "SET s3_access_key_id='bench'; SET s3_secret_access_key='benchbench'; SET s3_region='us-east-1';"
    )
    return d.execute(sql_expr.format(T=f"iceberg_scan('{loc}')")).fetchall()


# ── AWS SigV4 verification (independent Python implementation) ──────────

def rfc3986(s):
    return urllib.parse.quote(s, safe="-._~")


def sigv4_canonical_uri(encoded_path, service):
    path = encoded_path or "/"
    if service == "s3":
        return path
    return "/".join(rfc3986(seg) for seg in path.split("/"))


def _hmac(key, msg):
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def verify_sigv4(method, target, headers, body, service, region, akid, secret, session_token):
    path, _, raw_q = target.partition("?")
    amz_date = headers.get("x-amz-date", "")
    got_sha = headers.get("x-amz-content-sha256", "")
    got_auth = headers.get("authorization", "")
    got_tok = headers.get("x-amz-security-token")
    host = headers.get("host", "")

    if not amz_date or not got_auth:
        return False, "missing x-amz-date or authorization header"
    body_sha = hashlib.sha256(body).hexdigest()
    if got_sha != body_sha:
        return False, f"x-amz-content-sha256 mismatch: got {got_sha}, want {body_sha}"
    if session_token is not None and got_tok != session_token:
        return False, f"x-amz-security-token mismatch: got {got_tok!r}"

    # Parse signed headers from Authorization so we validate exact signature
    # while still asserting the required headers are signed.
    qpairs = []
    if raw_q:
        for part in raw_q.split("&"):
            if not part:
                continue
            k, _, v = part.partition("=")
            qpairs.append((rfc3986(urllib.parse.unquote(k)), rfc3986(urllib.parse.unquote(v))))
    qpairs.sort()
    canonical_query = "&".join(f"{k}={v}" for k, v in qpairs)

    hdr_map = {
        "host": host.strip(),
        "x-amz-content-sha256": body_sha,
        "x-amz-date": amz_date.strip(),
    }
    if session_token is not None:
        hdr_map["x-amz-security-token"] = session_token
    signed_names = sorted(hdr_map.keys())
    canonical_headers = "".join(f"{k}:{hdr_map[k]}\n" for k in signed_names)
    signed_headers = ";".join(signed_names)

    canon_uri = sigv4_canonical_uri(path, service)
    canon_req = f"{method}\n{canon_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{body_sha}"
    date = amz_date[:8]
    scope = f"{date}/{region}/{service}/aws4_request"
    sts = f"AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{hashlib.sha256(canon_req.encode('utf-8')).hexdigest()}"

    k_date = _hmac(("AWS4" + secret).encode("utf-8"), date)
    k_region = _hmac(k_date, region)
    k_service = _hmac(k_region, service)
    k_signing = _hmac(k_service, "aws4_request")
    sig = hmac.new(k_signing, sts.encode("utf-8"), hashlib.sha256).hexdigest()

    want_auth = f"AWS4-HMAC-SHA256 Credential={akid}/{scope}, SignedHeaders={signed_headers}, Signature={sig}"
    if got_auth != want_auth:
        return False, f"SigV4 mismatch for {method} {target} (svc={service}, region={region})\n  got : {got_auth}\n  want: {want_auth}"
    return True, ""


# ── AWS S3 Tables & Glue Gateway fronting real iceberg-rest-fixture ─────

class ThreadingHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


def start_aws_gateway(service, region, prefix_encoded, use_storage_credentials=True):
    stats = {"sig_ok": 0, "sig_fail": 0, "vended_ok": 0}
    lock = threading.Lock()

    class Handler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):
            pass

        def _handle(self):
            length = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(length) if length > 0 else b""
            hdrs = {k.lower(): v for k, v in self.headers.items()}
            ok, why = verify_sigv4(
                self.command, self.path, hdrs, body,
                service, region, CAT_AKID, CAT_SECRET, CAT_TOKEN,
            )
            if not ok:
                with lock:
                    stats["sig_fail"] += 1
                msg = json.dumps({"error": {"message": why, "type": "InvalidSignatureException", "code": 403}}).encode()
                self.send_response(403)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(msg)))
                self.end_headers()
                self.wfile.write(msg)
                return

            with lock:
                stats["sig_ok"] += 1

            path_only, _, query = self.path.partition("?")
            if self.command == "GET" and path_only == "/iceberg/v1/config":
                resp = json.dumps({
                    "overrides": {"prefix": prefix_encoded} if prefix_encoded else {},
                    "defaults": {},
                }).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(resp)))
                self.end_headers()
                self.wfile.write(resp)
                return

            # Strip /iceberg/v1[/<prefix_encoded>] and forward to real apache/iceberg-rest-fixture
            base = "/iceberg/v1/"
            if prefix_encoded:
                expected_pref = f"{base}{prefix_encoded}/"
                if not path_only.startswith(expected_pref):
                    msg = f"missing encoded prefix {expected_pref!r} in {path_only!r}".encode()
                    self.send_response(400)
                    self.send_header("Content-Length", str(len(msg)))
                    self.end_headers()
                    self.wfile.write(msg)
                    return
                rest = path_only[len(expected_pref):]
            else:
                if not path_only.startswith(base):
                    self.send_response(404)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                rest = path_only[len(base):]

            # Check X-Iceberg-Access-Delegation on load_table & create_table
            segs = [s for s in rest.split("/") if s]
            is_load = self.command == "GET" and len(segs) == 4 and segs[0] == "namespaces" and segs[2] == "tables"
            is_create = self.command == "POST" and len(segs) == 3 and segs[0] == "namespaces" and segs[2] == "tables"
            if is_load or is_create:
                if hdrs.get("x-iceberg-access-delegation") != "vended-credentials":
                    msg = b'{"error":{"message":"missing X-Iceberg-Access-Delegation: vended-credentials","code":400}}'
                    self.send_response(400)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(msg)))
                    self.end_headers()
                    self.wfile.write(msg)
                    return

            upstream_url = f"{ICECAT_UPSTREAM}/v1/{rest}" + (f"?{query}" if query else "")
            req_headers = {}
            if body:
                req_headers["Content-Type"] = hdrs.get("content-type", "application/json")
            req = urllib.request.Request(upstream_url, data=body if body else None, headers=req_headers, method=self.command)
            try:
                with urllib.request.urlopen(req) as resp:
                    status = resp.status
                    resp_body = resp.read()
                    ct = resp.headers.get("Content-Type", "application/json")
            except urllib.error.HTTPError as e:
                status = e.code
                resp_body = e.read()
                ct = e.headers.get("Content-Type", "application/json")

            if status == 200 and (is_load or is_create) and resp_body:
                doc = json.loads(resp_body.decode("utf-8"))
                loc = doc.get("metadata", {}).get("location", "")
                cfg = dict(doc.get("config") or {})
                cfg["s3.endpoint"] = MINIO_ENDPOINT
                if use_storage_credentials and is_load and loc:
                    doc["config"] = cfg
                    doc["storage-credentials"] = [{
                        "prefix": loc,
                        "config": {
                            "s3.access-key-id": MINIO_AKID,
                            "s3.secret-access-key": MINIO_SECRET,
                            "client.region": "us-east-1",
                        },
                    }]
                else:
                    cfg["s3.access-key-id"] = MINIO_AKID
                    cfg["s3.secret-access-key"] = MINIO_SECRET
                    cfg["client.region"] = "us-east-1"
                    doc["config"] = cfg
                resp_body = json.dumps(doc).encode("utf-8")
                with lock:
                    stats["vended_ok"] += 1

            self.send_response(status)
            if resp_body:
                self.send_header("Content-Type", ct)
            self.send_header("Content-Length", str(len(resp_body)))
            self.end_headers()
            if resp_body:
                self.wfile.write(resp_body)

        do_GET = do_POST = do_PUT = do_DELETE = do_HEAD = _handle

    srv = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    port = srv.server_address[1]
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    return srv, port, stats


# ── GCP BigLake REST + GCS v1 + RSA-2048 OAuth2 Server ──────────────────

def b64url_decode(s):
    s += "=" * ((4 - len(s) % 4) % 4)
    return base64.urlsafe_b64decode(s.encode("ascii"))


def start_biglake_and_gcs_servers(
    bucket="biglake-e2e-bkt",
    project="apitap-biglake-e2e",
    vend_gcs_token=True,
):
    tmpdir = tempfile.TemporaryDirectory(prefix="apitap_biglake_e2e_")
    priv_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pub_key = priv_key.public_key()
    pem = priv_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    ).decode("ascii")

    vended_gcs_tok = "vended-gcs-only-tok"
    sa_cat_tok = "gcp-sa-cat-tok"
    static_cat_tok = "gcp-static-cat-tok"

    lock = threading.Lock()
    stats = {
        "oauth_jwt_ok": 0,
        "bl_calls": 0,
        "bl_auth_fail": 0,
        "vended_ok": 0,
        "gcs_media_puts": 0,
        "gcs_resumable_chunks": 0,
        "gcs_range_gets": 0,
        "gcs_gets": 0,
        "created_namespaces": [],
    }
    namespaces = set()
    tables = {}  # (ns_tuple, table_name) -> table metadata dict
    sessions = {}  # sid -> (bkt, obj_name, bytearray)
    next_sid = [1]

    def gcs_path(bkt, name):
        p = os.path.join(tmpdir.name, bkt, name.lstrip("/"))
        os.makedirs(os.path.dirname(p), exist_ok=True)
        return p

    # GCS JSON API v1 Server
    class GcsHandler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):
            pass

        def _send(self, code, body=b"", headers=()):
            self.send_response(code)
            for k, v in headers:
                self.send_header(k, v)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if body:
                self.wfile.write(body)

        def _handle(self):
            length = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(length) if length > 0 else b""
            hdrs = {k.lower(): v for k, v in self.headers.items()}
            path, _, raw_q = self.path.partition("?")
            q = urllib.parse.parse_qs(raw_q, keep_blank_values=True)

            # Resumable upload chunk PUT /upload/session/<sid>
            if self.command == "PUT" and path.startswith("/upload/session/"):
                sid = path[len("/upload/session/"):]
                cr = hdrs.get("content-range", "")
                if not cr.startswith("bytes "):
                    self._send(400, b"missing Content-Range")
                    return
                span, _, total_s = cr[len("bytes "):].partition("/")
                with lock:
                    if sid not in sessions:
                        self._send(404, b"unknown session")
                        return
                    bkt, obj_name, buf = sessions[sid]
                    if span != "*":
                        start_s, _, end_s = span.partition("-")
                        start, end = int(start_s), int(end_s)
                        if start != len(buf) or (end - start + 1) != len(body):
                            self._send(400, f"bad range {cr} for len={len(buf)} body={len(body)}".encode())
                            return
                        buf.extend(body)
                    stats["gcs_resumable_chunks"] += 1
                    if total_s == "*":
                        if len(body) == 0 or (len(body) % GCS_ALIGN) != 0:
                            self._send(400, f"non-final resumable chunk not 256 KiB aligned: {len(body)}".encode())
                            return
                        rng = f"bytes=0-{len(buf) - 1}"
                        self._send(308, b"", [("Range", rng)])
                        return
                    total = int(total_s)
                    if len(buf) != total:
                        self._send(400, f"final length mismatch {len(buf)} != {total}".encode())
                        return
                    data = bytes(buf)
                    del sessions[sid]
                with open(gcs_path(bkt, obj_name), "wb") as f:
                    f.write(data)
                self._send(200, b"{}", [("Content-Type", "application/json")])
                return

            if self.command == "DELETE" and path.startswith("/upload/session/"):
                sid = path[len("/upload/session/"):]
                with lock:
                    sessions.pop(sid, None)
                self._send(204, b"")
                return

            # Every non-session GCS API call MUST carry the expected GCS token!
            want_gcs_tok = vended_gcs_tok if vend_gcs_token else static_cat_tok
            if hdrs.get("authorization") != f"Bearer {want_gcs_tok}":
                self._send(401, f"GCS missing expected token: {hdrs.get('authorization')!r}".encode())
                return

            # POST /upload/storage/v1/b/<bkt>/o?uploadType=...&name=...
            if self.command == "POST" and path.startswith("/upload/storage/v1/b/") and path.endswith("/o"):
                bkt = path[len("/upload/storage/v1/b/"):-2]
                utype = (q.get("uploadType") or [""])[0]
                name = (q.get("name") or [""])[0]
                if utype == "media":
                    with open(gcs_path(bkt, name), "wb") as f:
                        f.write(body)
                    with lock:
                        stats["gcs_media_puts"] += 1
                    self._send(200, b"{}", [("Content-Type", "application/json")])
                    return
                if utype == "resumable":
                    with lock:
                        sid = str(next_sid[0])
                        next_sid[0] += 1
                        sessions[sid] = (bkt, name, bytearray())
                    loc = f"http://127.0.0.1:{gcs_port}/upload/session/{sid}"
                    self._send(200, b"", [("Location", loc)])
                    return

            # GET /storage/v1/b/<bkt>/o/<enc_name>?alt=media
            if self.command == "GET" and path.startswith("/storage/v1/b/") and "/o/" in path:
                rest = path[len("/storage/v1/b/"):]
                bkt, _, enc_name = rest.partition("/o/")
                name = urllib.parse.unquote(enc_name)
                fp = os.path.join(tmpdir.name, bkt, name.lstrip("/"))
                if not os.path.isfile(fp):
                    self._send(404, b"not found")
                    return
                data = open(fp, "rb").read()
                if "range" in hdrs and hdrs["range"].startswith("bytes="):
                    a_s, _, b_s = hdrs["range"][len("bytes="):].partition("-")
                    start = int(a_s)
                    end = min(int(b_s), len(data) - 1)
                    with lock:
                        stats["gcs_range_gets"] += 1
                    self._send(206, data[start:end + 1])
                else:
                    with lock:
                        stats["gcs_gets"] += 1
                    self._send(200, data)
                return

            # GET /storage/v1/b/<bkt>/o?prefix=...
            if self.command == "GET" and path.startswith("/storage/v1/b/") and path.endswith("/o"):
                bkt = path[len("/storage/v1/b/"):-2]
                prefix = (q.get("prefix") or [""])[0]
                bkt_root = os.path.join(tmpdir.name, bkt)
                items = []
                if os.path.isdir(bkt_root):
                    for root, _, files in os.walk(bkt_root):
                        for fn in files:
                            rel = os.path.relpath(os.path.join(root, fn), bkt_root).replace(os.sep, "/")
                            if rel.startswith(prefix):
                                items.append({"name": rel})
                self._send(200, json.dumps({"items": items}).encode(), [("Content-Type", "application/json")])
                return

            # DELETE /storage/v1/b/<bkt>/o/<enc_name>
            if self.command == "DELETE" and path.startswith("/storage/v1/b/") and "/o/" in path:
                rest = path[len("/storage/v1/b/"):]
                bkt, _, enc_name = rest.partition("/o/")
                name = urllib.parse.unquote(enc_name)
                fp = os.path.join(tmpdir.name, bkt, name.lstrip("/"))
                if os.path.isfile(fp):
                    os.remove(fp)
                self._send(204, b"")
                return

            self._send(404, f"unhandled GCS {self.command} {self.path}".encode())

        do_GET = do_POST = do_PUT = do_DELETE = _handle

    gcs_srv = ThreadingHTTPServer(("127.0.0.1", 0), GcsHandler)
    gcs_port = gcs_srv.server_address[1]
    threading.Thread(target=gcs_srv.serve_forever, daemon=True).start()

    # BigLake Iceberg REST + OAuth2 Token Server
    def max_field_id(schema):
        m = 0
        for f in schema.get("fields", []):
            m = max(m, int(f.get("id", 0)))
        return m

    class BigLakeHandler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):
            pass

        def _send(self, code, body=b"", headers=()):
            self.send_response(code)
            for k, v in headers:
                self.send_header(k, v)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if body:
                self.wfile.write(body)

        def _handle(self):
            length = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(length) if length > 0 else b""
            hdrs = {k.lower(): v for k, v in self.headers.items()}
            path, _, _ = self.path.partition("?")

            # 1. Local OAuth2 token endpoint verifying RS256 JWT assertion from gcp.rs!
            if self.command == "POST" and path == "/oauth2/token":
                form = urllib.parse.parse_qs(body.decode("utf-8"))
                jwt_str = (form.get("assertion") or [""])[0]
                parts = jwt_str.split(".")
                if len(parts) != 3:
                    self._send(400, b'{"error":"invalid_jwt"}')
                    return
                signing_input = f"{parts[0]}.{parts[1]}".encode("ascii")
                sig = b64url_decode(parts[2])
                try:
                    pub_key.verify(sig, signing_input, padding.PKCS1v15(), hashes.SHA256())
                except Exception as e:
                    self._send(401, json.dumps({"error": f"jwt_sig_invalid: {e}"}).encode())
                    return
                claims = json.loads(b64url_decode(parts[1]).decode("utf-8"))
                if claims.get("scope") != "https://www.googleapis.com/auth/cloud-platform":
                    self._send(400, json.dumps({"error": f"unexpected scope: {claims.get('scope')}"}).encode())
                    return
                with lock:
                    stats["oauth_jwt_ok"] += 1
                resp = json.dumps({"access_token": sa_cat_tok, "expires_in": 3600, "token_type": "Bearer"}).encode()
                self._send(200, resp, [("Content-Type", "application/json")])
                return

            # 2. BigLake catalog calls enforce Bearer auth + x-goog-user-project
            auth = hdrs.get("authorization", "")
            if auth not in (f"Bearer {sa_cat_tok}", f"Bearer {static_cat_tok}"):
                with lock:
                    stats["bl_auth_fail"] += 1
                self._send(401, b'{"error":{"message":"invalid bearer token","code":401}}', [("Content-Type", "application/json")])
                return
            if hdrs.get("x-goog-user-project") != project:
                with lock:
                    stats["bl_auth_fail"] += 1
                self._send(400, f'{{"error":{{"message":"missing/wrong x-goog-user-project: {hdrs.get("x-goog-user-project")}","code":400}}}}'.encode(), [("Content-Type", "application/json")])
                return

            with lock:
                stats["bl_calls"] += 1

            if self.command == "GET" and path == "/iceberg/v1/restcatalog/v1/config":
                resp = json.dumps({
                    "overrides": {"prefix": f"projects/{project}/catalogs/{bucket}"},
                    "defaults": {},
                }).encode()
                self._send(200, resp, [("Content-Type", "application/json")])
                return

            pref = f"/iceberg/v1/restcatalog/v1/projects/{project}/catalogs/{bucket}/"
            if not path.startswith(pref):
                self._send(404, b'{"error":{"message":"bad prefix","code":404}}', [("Content-Type", "application/json")])
                return
            rest = path[len(pref):]
            segs = [s for s in rest.split("/") if s]

            # POST namespaces
            if self.command == "POST" and segs == ["namespaces"]:
                doc = json.loads(body.decode("utf-8"))
                ns = tuple(doc["namespace"])
                with lock:
                    if ns not in namespaces:
                        namespaces.add(ns)
                        stats["created_namespaces"].append(list(ns))
                self._send(200, json.dumps({"namespace": list(ns), "properties": {}}).encode(), [("Content-Type", "application/json")])
                return

            # GET namespaces/<ns>
            if self.command == "GET" and len(segs) == 2 and segs[0] == "namespaces":
                ns = tuple(urllib.parse.unquote(segs[1]).split("\x1f"))
                with lock:
                    exists = ns in namespaces
                if exists:
                    self._send(200, json.dumps({"namespace": list(ns), "properties": {}}).encode(), [("Content-Type", "application/json")])
                else:
                    self._send(404, b'{"error":{"message":"namespace not found","code":404}}', [("Content-Type", "application/json")])
                return

            # POST namespaces/<ns>/tables (create_table)
            if self.command == "POST" and len(segs) == 3 and segs[0] == "namespaces" and segs[2] == "tables":
                if hdrs.get("x-iceberg-access-delegation") != "vended-credentials":
                    self._send(400, b'{"error":{"message":"missing vended-credentials header","code":400}}', [("Content-Type", "application/json")])
                    return
                ns = tuple(urllib.parse.unquote(segs[1]).split("\x1f"))
                doc = json.loads(body.decode("utf-8"))
                tname = doc["name"]
                schema = doc["schema"]
                schema.setdefault("schema-id", 0)
                loc = f"gs://{bucket}/{'/'.join(ns)}/{tname}"
                meta = {
                    "format-version": 2,
                    "table-uuid": str(uuid.uuid4()),
                    "location": loc,
                    "last-sequence-number": 0,
                    "last-updated-ms": int(time.time() * 1000),
                    "last-column-id": max_field_id(schema),
                    "current-schema-id": schema["schema-id"],
                    "schemas": [schema],
                    "default-spec-id": 0,
                    "partition-specs": [{"spec-id": 0, "fields": []}],
                    "last-partition-id": 999,
                    "default-sort-order-id": 0,
                    "sort-orders": [{"order-id": 0, "fields": []}],
                    "properties": dict(doc.get("properties") or {}),
                    "snapshots": [],
                    "refs": {},
                }
                with lock:
                    tables[(ns, tname)] = meta
                    stats["vended_ok"] += 1
                cfg = {"gcs.oauth2.token": vended_gcs_tok} if vend_gcs_token else {}
                resp = json.dumps({"metadata": meta, "config": cfg}).encode()
                self._send(200, resp, [("Content-Type", "application/json")])
                return

            # GET namespaces/<ns>/tables/<tbl> (load_table)
            if self.command == "GET" and len(segs) == 4 and segs[0] == "namespaces" and segs[2] == "tables":
                if hdrs.get("x-iceberg-access-delegation") != "vended-credentials":
                    self._send(400, b'{"error":{"message":"missing vended-credentials header","code":400}}', [("Content-Type", "application/json")])
                    return
                ns = tuple(urllib.parse.unquote(segs[1]).split("\x1f"))
                tname = urllib.parse.unquote(segs[3])
                with lock:
                    meta = tables.get((ns, tname))
                    if meta is not None:
                        stats["vended_ok"] += 1
                        cfg = {"gcs.oauth2.token": vended_gcs_tok} if vend_gcs_token else {}
                        resp = json.dumps({"metadata": meta, "config": cfg}).encode()
                    else:
                        resp = None
                if resp is None:
                    self._send(404, b'{"error":{"message":"table not found","code":404}}', [("Content-Type", "application/json")])
                else:
                    self._send(200, resp, [("Content-Type", "application/json")])
                return

            # POST namespaces/<ns>/tables/<tbl> (commit_table)
            if self.command == "POST" and len(segs) == 4 and segs[0] == "namespaces" and segs[2] == "tables":
                ns = tuple(urllib.parse.unquote(segs[1]).split("\x1f"))
                tname = urllib.parse.unquote(segs[3])
                doc = json.loads(body.decode("utf-8"))
                with lock:
                    meta = tables.get((ns, tname))
                    if meta is None:
                        self._send(404, b'{"error":{"message":"table not found","code":404}}', [("Content-Type", "application/json")])
                        return
                    for upd in doc.get("updates", []):
                        act = upd.get("action")
                        if act == "add-snapshot":
                            snap = upd["snapshot"]
                            meta["snapshots"].append(snap)
                            seq = int(snap.get("sequence-number", 0))
                            meta["last-sequence-number"] = max(meta["last-sequence-number"], seq)
                        elif act == "set-snapshot-ref":
                            ref_name = upd.get("ref-name", "main")
                            sid = upd["snapshot-id"]
                            meta["refs"][ref_name] = {"snapshot-id": sid, "type": upd.get("type", "branch")}
                            if ref_name == "main":
                                meta["current-snapshot-id"] = sid
                        elif act == "set-properties":
                            for k, v in (upd.get("updates") or {}).items():
                                meta["properties"][k] = str(v)
                        elif act == "remove-properties":
                            for k in (upd.get("removals") or []):
                                meta["properties"].pop(k, None)
                        elif act == "remove-snapshots":
                            drop_ids = set(upd.get("snapshot-ids") or [])
                            meta["snapshots"] = [s for s in meta["snapshots"] if s["snapshot-id"] not in drop_ids]
                        elif act == "add-schema":
                            meta["schemas"].append(upd["schema"])
                            meta["last-column-id"] = max(meta["last-column-id"], max_field_id(upd["schema"]))
                        elif act == "set-current-schema":
                            sid = upd["schema-id"]
                            if sid == -1:
                                sid = meta["schemas"][-1]["schema-id"]
                            meta["current-schema-id"] = sid
                    meta["last-updated-ms"] = int(time.time() * 1000)
                    resp = json.dumps({"metadata": meta}).encode()
                self._send(200, resp, [("Content-Type", "application/json")])
                return

            # DELETE namespaces/<ns>/tables/<tbl>
            if self.command == "DELETE" and len(segs) == 4 and segs[0] == "namespaces" and segs[2] == "tables":
                ns = tuple(urllib.parse.unquote(segs[1]).split("\x1f"))
                tname = urllib.parse.unquote(segs[3])
                with lock:
                    tables.pop((ns, tname), None)
                self._send(204, b"")
                return

            self._send(404, f"unhandled BigLake {self.command} {self.path}".encode())

        do_GET = do_POST = do_DELETE = _handle

    bl_srv = ThreadingHTTPServer(("127.0.0.1", 0), BigLakeHandler)
    bl_port = bl_srv.server_address[1]
    threading.Thread(target=bl_srv.serve_forever, daemon=True).start()

    sa_path = os.path.join(tmpdir.name, "sa.json")
    with open(sa_path, "w") as f:
        json.dump({
            "type": "service_account",
            "project_id": project,
            "private_key_id": "test-key-id",
            "private_key": pem,
            "client_email": f"ice@{project}.iam.gserviceaccount.com",
            "client_id": "1234567890",
            "token_uri": f"http://127.0.0.1:{bl_port}/oauth2/token",
        }, f)

    def gs_to_local(uri):
        assert uri.startswith(f"gs://{bucket}/"), f"unexpected gs uri: {uri}"
        return os.path.join(tmpdir.name, bucket, uri[len(f"gs://{bucket}/"):])

    def read_gs_table_rows(ns_tuple, tname, pk_col="id"):
        """Read Iceberg v2 gs:// table independently via DuckDB read_avro + read_parquet."""
        with lock:
            meta = tables[(ns_tuple, tname)]
        cur_id = meta.get("current-snapshot-id")
        if cur_id is None:
            return []
        snap = next(s for s in meta["snapshots"] if s["snapshot-id"] == cur_id)
        ml_local = gs_to_local(snap["manifest-list"])
        d = duckdb.connect()
        d.execute("INSTALL avro; LOAD avro; SET threads=2; SET memory_limit='1GB';")
        manifests = d.execute(
            f"SELECT manifest_path, content, sequence_number FROM read_avro('{ml_local}')"
        ).fetchall()
        data_files = []  # (seq, local_path)
        del_files = []   # (seq, local_path)
        for mpath, mcontent, mseq in manifests:
            mloc = gs_to_local(mpath)
            entries = d.execute(
                f"SELECT status, sequence_number, data_file.file_path, data_file.content "
                f"FROM read_avro('{mloc}') WHERE status != 2"
            ).fetchall()
            for _status, eseq, fpath, fcontent in entries:
                seq = int(eseq if eseq is not None else mseq)
                floc = gs_to_local(fpath)
                if int(fcontent) == 0:
                    data_files.append((seq, floc))
                elif int(fcontent) == 2:
                    del_files.append((seq, floc))
        if not data_files:
            return []
        data_union = " UNION ALL ".join(
            f"SELECT *, {seq}::BIGINT AS _ice_seq FROM read_parquet('{p}')" for seq, p in data_files
        )
        if del_files:
            del_union = " UNION ALL ".join(
                f"SELECT {pk_col} AS _del_pk, {seq}::BIGINT AS _del_seq FROM read_parquet('{p}')"
                for seq, p in del_files
            )
            sql = f"""
                WITH d AS ({data_union}),
                     eq AS ({del_union})
                SELECT * EXCLUDE (_ice_seq)
                FROM d
                WHERE NOT EXISTS (
                    SELECT 1 FROM eq WHERE eq._del_pk = d.{pk_col} AND eq._del_seq > d._ice_seq
                )
                ORDER BY {pk_col}
            """
        else:
            sql = f"WITH d AS ({data_union}) SELECT * EXCLUDE (_ice_seq) FROM d ORDER BY {pk_col}"
        return d.execute(sql).fetchall()

    return {
        "tmpdir": tmpdir,
        "bl_srv": bl_srv,
        "bl_port": bl_port,
        "gcs_srv": gcs_srv,
        "gcs_port": gcs_port,
        "sa_path": sa_path,
        "bucket": bucket,
        "project": project,
        "static_cat_tok": static_cat_tok,
        "stats": stats,
        "tables": tables,
        "read_rows": read_gs_table_rows,
    }


# ── Test Scenarios ──────────────────────────────────────────────────────

def test_aws_s3tables():
    ns = "s3t_e2e_ns"
    arn = "arn:aws:s3tables:us-east-1:123456789012:bucket/my-table-bucket"
    arn_enc = urllib.parse.quote(arn, safe="")
    srv, port, stats = start_aws_gateway("s3tables", "us-east-1", arn_enc, use_storage_credentials=True)
    t_pg = "cloud_s3t_pg"
    t_pg_cdc = "cloud_s3t_pg_cdc"
    t_my_cdc = "cloud_s3t_my_cdc"
    base_url = (
        f"iceberg://127.0.0.1:{port}/{ns}"
        f"?base=iceberg&warehouse={arn_enc}"
        f"&auth=sigv4&signing_name=s3tables&signing_region=us-east-1"
        f"&access_key_id={CAT_AKID}&secret_access_key={CAT_SECRET}&session_token={CAT_TOKEN}&tls=0"
    )
    bad_url = base_url.replace(CAT_SECRET, "WRONG_SECRET_KEY")

    try:
        for t in (t_pg, t_pg_cdc, t_my_cdc):
            icecat_drop(ns, t)
        pg_drop_slots_for(t_pg)
        pg_drop_slots_for(t_pg_cdc)
        my(f"DROP TABLE IF EXISTS `{t_my_cdc}`;")

        # 1. Negative SigV4 test: wrong secret refused with 403 before creating table
        pg(f"CREATE TABLE {t_pg} (id bigint PRIMARY KEY, amount numeric(12,2), label text, ts timestamp);"
           f"INSERT INTO {t_pg} SELECT i, (i * 1.25)::numeric(12,2), 'row_' || i, "
           f"'2026-01-01'::timestamp + make_interval(secs => i) FROM generate_series(1, 1000) i;")
        try:
            apitap.transfer(PG_URL, bad_url, table=f"public.{t_pg}", mode="replace")
            raise AssertionError("wrong SigV4 secret was accepted")
        except Exception as e:
            assert "403" in str(e) or "InvalidSignature" in str(e), f"unexpected error: {e}"
        assert stats["sig_fail"] >= 1
        print("  [S3 Tables] negative 403 SigV4 refusal: OK")

        # 2. Replace (1,000 rows)
        apitap.transfer(PG_URL, base_url, table=f"public.{t_pg}", mode="replace")
        got = duck_s3_scan(ns, t_pg, "SELECT count(*), sum(id), sum(CAST(amount AS DECIMAL(18,2))) FROM {T}")[0]
        assert got == (1000, 500500, 625625), f"S3 Tables replace mismatch: {got}"

        # 3. Append (+250 rows + idle) using cursor="ts"
        pg(f"INSERT INTO {t_pg} SELECT i, (i * 1.25)::numeric(12,2), 'row_' || i, "
           f"'2026-01-01'::timestamp + make_interval(secs => i) FROM generate_series(1001, 1250) i;")
        apitap.transfer(PG_URL, base_url, table=f"public.{t_pg}", mode="append", cursor="ts")
        r_idle_app = apitap.transfer(PG_URL, base_url, table=f"public.{t_pg}", mode="append", cursor="ts")
        assert r_idle_app.rows == 0, f"expected idle append 0 rows, got {r_idle_app.rows}"
        got = duck_s3_scan(ns, t_pg, "SELECT count(*), sum(id) FROM {T}")[0]
        assert got == (1250, 1250 * 1251 // 2), f"S3 Tables append mismatch: {got}"

        # 4. Merge (update 100 rows bumping ts + insert 50 rows + idle merge)
        pg(f"UPDATE {t_pg} SET label = 'upd_' || id, amount = (id * 2.00)::numeric(12,2), "
           f"ts = '2026-01-02'::timestamp + make_interval(secs => id) WHERE id BETWEEN 1151 AND 1250;"
           f"INSERT INTO {t_pg} SELECT i, (i * 1.25)::numeric(12,2), 'row_' || i, "
           f"'2026-01-02'::timestamp + make_interval(secs => i) FROM generate_series(1251, 1300) i;")
        apitap.transfer(PG_URL, base_url, table=f"public.{t_pg}", mode="merge", cursor="ts")
        r_idle_mrg = apitap.transfer(PG_URL, base_url, table=f"public.{t_pg}", mode="merge", cursor="ts")
        assert r_idle_mrg.rows == 0, f"expected idle merge 0 rows, got {r_idle_mrg.rows}"
        want_pg = pg(f"SELECT count(*) || '|' || sum(id) || '|' || sum(amount)::text || '|' || count(*) FILTER (WHERE label LIKE 'upd_%') FROM {t_pg}")
        got = duck_s3_scan(ns, t_pg, "SELECT count(*), sum(id), sum(CAST(amount AS DECIMAL(18,2))), count(*) FILTER (WHERE label LIKE 'upd_%') FROM {T}")[0]
        got_s = f"{got[0]}|{got[1]}|{got[2]:.2f}|{got[3]}"
        assert got_s == want_pg, f"S3 Tables merge mismatch: {got_s} vs {want_pg}"
        print("  [S3 Tables] PG replace + append (+idle) + merge (+idle): OK (DuckDB exact)")

        # 5. Postgres log_based CDC (bootstrap + INSERT + UPDATE + DELETE)
        pg(f"CREATE TABLE {t_pg_cdc} (id bigint PRIMARY KEY, val text NOT NULL);"
           f"INSERT INTO {t_pg_cdc} SELECT i, 'init_' || i FROM generate_series(1, 200) i;")
        apitap.transfer(PG_URL, base_url, table=f"public.{t_pg_cdc}", mode="log_based")
        pg(f"INSERT INTO {t_pg_cdc} VALUES (201, 'ins_201'), (202, 'ins_202');"
           f"UPDATE {t_pg_cdc} SET val = 'upd_10' WHERE id = 10;"
           f"DELETE FROM {t_pg_cdc} WHERE id IN (1, 2, 3);")
        apitap.transfer(PG_URL, base_url, table=f"public.{t_pg_cdc}", mode="log_based")
        want_rows = [tuple(line.split("|")) for line in pg(f"SELECT id::text || '|' || val FROM {t_pg_cdc} ORDER BY id").splitlines()]
        got_rows = [(str(r[0]), r[1]) for r in duck_s3_scan(ns, t_pg_cdc, "SELECT id, val FROM {T} ORDER BY id")]
        assert got_rows == want_rows, f"S3 Tables PG CDC mismatch: {len(got_rows)} vs {len(want_rows)}"
        print("  [S3 Tables] PG log_based CDC (bootstrap + I/U/D): OK (DuckDB exact)")

        # 6. MySQL log_based CDC (mysnap default + general binlog APITAP_MY_SNAP_CDC=0 + TRUNCATE)
        my(f"CREATE TABLE `{t_my_cdc}` (id BIGINT PRIMARY KEY, val VARCHAR(64) NOT NULL);"
           f"INSERT INTO `{t_my_cdc}` VALUES (1,'a'),(2,'b'),(3,'c'),(4,'d'),(5,'e');")
        apitap.transfer(MY_URL, base_url, table=t_my_cdc, mode="log_based")
        my(f"INSERT INTO `{t_my_cdc}` VALUES (6,'f'),(7,'g');"
           f"UPDATE `{t_my_cdc}` SET val='b2' WHERE id=2;"
           f"DELETE FROM `{t_my_cdc}` WHERE id=4;")
        apitap.transfer(MY_URL, base_url, table=t_my_cdc, mode="log_based")
        want_my = [tuple(line.split("\t")) for line in my(f"SELECT id, val FROM `{t_my_cdc}` ORDER BY id").splitlines()]
        got_my = [(str(r[0]), r[1]) for r in duck_s3_scan(ns, t_my_cdc, "SELECT id, val FROM {T} ORDER BY id")]
        assert got_my == want_my, f"S3 Tables MySQL CDC (mysnap) mismatch: {got_my} vs {want_my}"

        # Force general binlog lane + TRUNCATE
        os.environ["APITAP_MY_SNAP_CDC"] = "0"
        try:
            my(f"UPDATE `{t_my_cdc}` SET val='c2' WHERE id=3; DELETE FROM `{t_my_cdc}` WHERE id=1;")
            apitap.transfer(MY_URL, base_url, table=t_my_cdc, mode="log_based")
            want_my = [tuple(line.split("\t")) for line in my(f"SELECT id, val FROM `{t_my_cdc}` ORDER BY id").splitlines()]
            got_my = [(str(r[0]), r[1]) for r in duck_s3_scan(ns, t_my_cdc, "SELECT id, val FROM {T} ORDER BY id")]
            assert got_my == want_my, f"S3 Tables MySQL CDC (binlog) mismatch: {got_my} vs {want_my}"

            my(f"TRUNCATE TABLE `{t_my_cdc}`; INSERT INTO `{t_my_cdc}` VALUES (99,'after_trunc');")
            apitap.transfer(MY_URL, base_url, table=t_my_cdc, mode="log_based")
            got_my = [(str(r[0]), r[1]) for r in duck_s3_scan(ns, t_my_cdc, "SELECT id, val FROM {T} ORDER BY id")]
            assert got_my == [("99", "after_trunc")], f"S3 Tables MySQL TRUNCATE mismatch: {got_my}"
        finally:
            os.environ.pop("APITAP_MY_SNAP_CDC", None)
        print(f"  [S3 Tables] MySQL log_based CDC (mysnap + binlog + TRUNCATE): OK (sig_ok={stats['sig_ok']}, vended={stats['vended_ok']})")
        assert stats["sig_ok"] >= 15 and stats["vended_ok"] >= 8
        # 7. Verify S3-Tables-managed catalog-property guard left ZERO apitap.run.*
        #    properties and ZERO metadata/apitap-runs/ S3 marker objects!
        for tbl in (t_pg, t_pg_cdc, t_my_cdc):
            with urllib.request.urlopen(f"{ICECAT_UPSTREAM}/v1/namespaces/{ns}/tables/{tbl}") as r:
                meta = json.loads(r.read())["metadata"]
            leftover_props = [k for k in meta.get("properties", {}) if k.startswith("apitap.run.")]
            assert not leftover_props, f"leftover apitap.run.* properties on {tbl}: {leftover_props}"
            loc = meta["location"].rstrip("/")
            rel = loc.split("://", 1)[1]
            chk = subprocess.run(
                ["docker", "exec", "apitap-bench-minio", "sh", "-c",
                 f"ls -A /data/{rel}/metadata/apitap-runs 2>/dev/null || true"],
                capture_output=True, text=True,
            )
            assert not chk.stdout.strip(), f"S3 Tables wrote forbidden S3 claim objects on {tbl}: {chk.stdout}"
        print("  [S3 Tables] zero S3 claim objects & zero leftover apitap.run.* properties: OK")
    finally:
        for t in (t_pg, t_pg_cdc, t_my_cdc):
            icecat_drop(ns, t)
        icecat_drop_ns(ns)
        pg_drop_slots_for(t_pg)
        pg_drop_slots_for(t_pg_cdc)
        my(f"DROP TABLE IF EXISTS `{t_my_cdc}`;")
        srv.shutdown()


def test_aws_glue():
    ns = "glue_e2e_ns"
    ns_loc = "glue_e2e_loc_ns"
    srv, port, stats = start_aws_gateway("glue", "eu-west-1", "", use_storage_credentials=False)
    t_pg = "cloud_glue_pg"
    t_my = "cloud_glue_my_cdc"
    base_url = (
        f"iceberg://127.0.0.1:{port}/{ns}"
        f"?base=iceberg&warehouse=123456789012"
        f"&auth=sigv4&signing_name=glue&signing_region=eu-west-1"
        f"&access_key_id={CAT_AKID}&secret_access_key={CAT_SECRET}&session_token={CAT_TOKEN}&tls=0"
    )
    custom_loc = "s3://apitap-bench/glue_custom_loc"
    loc_url = (
        f"iceberg://127.0.0.1:{port}/{ns_loc}"
        f"?base=iceberg&warehouse=123456789012"
        f"&location={urllib.parse.quote(custom_loc, safe='')}"
        f"&auth=sigv4&signing_name=glue&signing_region=eu-west-1"
        f"&access_key_id={CAT_AKID}&secret_access_key={CAT_SECRET}&session_token={CAT_TOKEN}&tls=0"
    )
    try:
        for t in (t_pg, t_my):
            icecat_drop(ns, t)
        icecat_drop(ns_loc, t_pg)
        icecat_drop_ns(ns_loc)
        pg_drop_slots_for(t_pg)
        my(f"DROP TABLE IF EXISTS `{t_my}`;")

        pg(f"CREATE TABLE {t_pg} (id bigint PRIMARY KEY, label text, ts timestamp NOT NULL);"
           f"INSERT INTO {t_pg} SELECT i, 'g_' || i, '2026-01-01'::timestamp + make_interval(secs => i) FROM generate_series(1, 500) i;")
        apitap.transfer(PG_URL, base_url, table=f"public.{t_pg}", mode="replace")
        pg(f"UPDATE {t_pg} SET label = 'g_upd_' || id, ts = '2026-01-02'::timestamp + make_interval(secs => id) WHERE id BETWEEN 451 AND 500;"
           f"INSERT INTO {t_pg} SELECT i, 'g_' || i, '2026-01-02'::timestamp + make_interval(secs => i) FROM generate_series(501, 550) i;")
        apitap.transfer(PG_URL, base_url, table=f"public.{t_pg}", mode="merge", cursor="ts")
        got = duck_s3_scan(ns, t_pg, "SELECT count(*), sum(id), count(*) FILTER (WHERE label LIKE 'g_upd_%') FROM {T}")[0]
        assert got == (550, 550 * 551 // 2, 50), f"Glue merge mismatch: {got}"

        # Explicit &location=s3://... propagates to namespace properties.location and table location
        apitap.transfer(PG_URL, loc_url, table=f"public.{t_pg}", mode="replace")
        with urllib.request.urlopen(f"{ICECAT_UPSTREAM}/v1/namespaces/{ns_loc}") as r:
            ns_doc = json.loads(r.read())
        assert ns_doc.get("properties", {}).get("location") == custom_loc, (
            f"expected namespace properties.location={custom_loc!r}, got {ns_doc}"
        )
        with urllib.request.urlopen(f"{ICECAT_UPSTREAM}/v1/namespaces/{ns_loc}/tables/{t_pg}") as r:
            tbl_doc = json.loads(r.read())
        want_tbl_loc = f"{custom_loc}/{t_pg}"
        assert tbl_doc["metadata"]["location"].rstrip("/") == want_tbl_loc, (
            f"expected table location={want_tbl_loc!r}, got {tbl_doc['metadata']['location']!r}"
        )
        got_loc = duck_s3_scan(ns_loc, t_pg, "SELECT count(*), sum(id) FROM {T}")[0]
        assert got_loc == (550, 550 * 551 // 2), f"Glue &location= replace mismatch: {got_loc}"

        my(f"CREATE TABLE `{t_my}` (id BIGINT PRIMARY KEY, name VARCHAR(64));"
           f"INSERT INTO `{t_my}` VALUES (1,'one'),(2,'two'),(3,'three');")
        apitap.transfer(MY_URL, base_url, table=t_my, mode="log_based")
        my(f"UPDATE `{t_my}` SET name='TWO' WHERE id=2; INSERT INTO `{t_my}` VALUES (4,'four'); DELETE FROM `{t_my}` WHERE id=1;")
        apitap.transfer(MY_URL, base_url, table=t_my, mode="log_based")
        got_my = [(str(r[0]), r[1]) for r in duck_s3_scan(ns, t_my, "SELECT id, name FROM {T} ORDER BY id")]
        assert got_my == [("2", "TWO"), ("3", "three"), ("4", "four")], f"Glue MySQL CDC mismatch: {got_my}"
        print(f"  [AWS Glue] PG replace+merge+&location= & MySQL log_based CDC: OK (DuckDB exact, sig_ok={stats['sig_ok']}, vended={stats['vended_ok']})")
        assert stats["sig_ok"] >= 10 and stats["vended_ok"] >= 4
    finally:
        for t in (t_pg, t_my):
            icecat_drop(ns, t)
        icecat_drop_ns(ns)
        icecat_drop(ns_loc, t_pg)
        icecat_drop_ns(ns_loc)
        pg_drop_slots_for(t_pg)
        my(f"DROP TABLE IF EXISTS `{t_my}`;")
        srv.shutdown()


def test_gcp_biglake_gcs():
    env = start_biglake_and_gcs_servers()
    ns = ("org", "analytics")
    bl_port = env["bl_port"]
    gcs_port = env["gcs_port"]
    sa_path = env["sa_path"]
    bkt = env["bucket"]
    proj = env["project"]
    stats = env["stats"]

    # Notice: NO ?project= on SA URL — auto-extracted from sa.json!
    sa_url = (
        f"iceberg://127.0.0.1:{bl_port}/org/analytics"
        f"?base=iceberg/v1/restcatalog&warehouse=gs%3A%2F%2F{bkt}"
        f"&auth=gcp&credentials={urllib.parse.quote(sa_path, safe='')}"
        f"&endpoint={urllib.parse.quote(f'http://127.0.0.1:{gcs_port}', safe='')}"
        f"&access_delegation=vended-credentials&tls=0"
    )
    tok_url = (
        f"iceberg://127.0.0.1:{bl_port}/org/analytics"
        f"?base=iceberg/v1/restcatalog&warehouse=gs%3A%2F%2F{bkt}"
        f"&auth=bearer&token={env['static_cat_tok']}&project={proj}"
        f"&endpoint={urllib.parse.quote(f'http://127.0.0.1:{gcs_port}', safe='')}"
        f"&access_delegation=vended-credentials&tls=0"
    )
    bad_tok_url = tok_url.replace(env["static_cat_tok"], "wrong-bearer-token")

    t_pg = "cloud_bl_pg"
    t_pg_tok = "cloud_bl_tok"
    t_pg_cdc = "cloud_bl_pg_cdc"
    t_my_cdc = "cloud_bl_my_cdc"

    try:
        for t in (t_pg, t_pg_tok, t_pg_cdc):
            pg_drop_slots_for(t)
        my(f"DROP TABLE IF EXISTS `{t_my_cdc}`;")

        # 1. Negative wrong-token 401 refusal
        pg(f"CREATE TABLE {t_pg_tok} (id bigint PRIMARY KEY, s text); INSERT INTO {t_pg_tok} VALUES (1,'a'),(2,'b');")
        try:
            apitap.transfer(PG_URL, bad_tok_url, table=f"public.{t_pg_tok}", mode="replace")
            raise AssertionError("wrong BigLake bearer token was accepted")
        except Exception as e:
            assert "401" in str(e), f"unexpected error: {e}"
        assert stats["bl_auth_fail"] >= 1

        # 2. Static bearer token URL mode
        apitap.transfer(PG_URL, tok_url, table=f"public.{t_pg_tok}", mode="replace")
        rows = env["read_rows"](ns, t_pg_tok)
        assert rows == [(1, "a"), (2, "b")], f"BigLake static token mismatch: {rows}"
        assert ["org"] in stats["created_namespaces"] and ["org", "analytics"] in stats["created_namespaces"]
        print("  [GCP BigLake gs://] 401 refusal + static bearer + multi-level namespace ['org','analytics']: OK")

        # 3. SA RSA-2048 JWT OAuth2 + multi-MiB 256 KiB resumable GCS replace
        # 150,000 wide unique rows with parallel=1 -> 2 Parquet row groups (131,072 + 18,928),
        # so row group 1 (> 8 MiB SEND_THRESHOLD) flushes mid-stream via GcsMultipart::put_recycled!
        pg(f"CREATE TABLE {t_pg} (id bigint PRIMARY KEY, payload text NOT NULL, ts timestamp NOT NULL);"
           f"INSERT INTO {t_pg} SELECT i, "
           f"md5(i::text) || md5((i*7)::text) || md5((i*13)::text) || md5((i*29)::text) || md5((i*43)::text) || md5((i*61)::text), "
           f"'2026-01-01'::timestamp + make_interval(secs => i) "
           f"FROM generate_series(1, 150000) i;")
        apitap.transfer(PG_URL, sa_url, table=f"public.{t_pg}", mode="replace", parallel=1)
        assert stats["oauth_jwt_ok"] >= 1, "expected RS256 JWT OAuth2 exchange"
        assert stats["gcs_resumable_chunks"] >= 2, f"expected multi-chunk 256 KiB resumable upload, got {stats['gcs_resumable_chunks']}"
        rows = env["read_rows"](ns, t_pg)
        assert len(rows) == 150000 and rows[0][0] == 1 and rows[-1][0] == 150000
        assert sum(r[0] for r in rows) == 150000 * 150001 // 2
        print(f"  [GCP BigLake gs://] RSA-2048 JWT OAuth2 + 150k wide replace ({stats['gcs_resumable_chunks']} resumable 256 KiB chunks): OK")

        # 4. Append (+500 rows + idle)
        pg(f"INSERT INTO {t_pg} SELECT i, md5(i::text) || '_app', "
           f"'2026-01-05'::timestamp + make_interval(secs => i) FROM generate_series(150001, 150500) i;")
        apitap.transfer(PG_URL, sa_url, table=f"public.{t_pg}", mode="append", cursor="ts")
        r_idle = apitap.transfer(PG_URL, sa_url, table=f"public.{t_pg}", mode="append", cursor="ts")
        assert r_idle.rows == 0
        rows = env["read_rows"](ns, t_pg)
        assert len(rows) == 150500 and sum(r[0] for r in rows) == 150500 * 150501 // 2

        # 5. Merge (update 200 rows bumping ts + insert 100 rows -> equality deletes + idle merge)
        pg(f"UPDATE {t_pg} SET payload = 'merged_' || id, ts = '2026-01-10'::timestamp + make_interval(secs => id) WHERE id BETWEEN 150301 AND 150500;"
           f"INSERT INTO {t_pg} SELECT i, 'new_' || i, '2026-01-10'::timestamp + make_interval(secs => i) FROM generate_series(150501, 150600) i;")
        apitap.transfer(PG_URL, sa_url, table=f"public.{t_pg}", mode="merge", cursor="ts")
        r_idle_m = apitap.transfer(PG_URL, sa_url, table=f"public.{t_pg}", mode="merge", cursor="ts")
        assert r_idle_m.rows == 0
        assert stats["gcs_range_gets"] >= 1, f"expected GCS Range GET on watermark bootstrap, got {stats['gcs_range_gets']}"
        rows = env["read_rows"](ns, t_pg)
        assert len(rows) == 150600 and sum(r[0] for r in rows) == 150600 * 150601 // 2
        merged_cnt = sum(1 for r in rows if r[1].startswith("merged_"))
        assert merged_cnt == 200, f"expected 200 merged rows, got {merged_cnt}"
        print(f"  [GCP BigLake gs://] PG append (+idle) + merge (+GCS Range GET={stats['gcs_range_gets']} + equality deletes + idle): OK")

        # 6. Postgres log_based CDC over gs://
        pg(f"CREATE TABLE {t_pg_cdc} (id bigint PRIMARY KEY, val text NOT NULL);"
           f"INSERT INTO {t_pg_cdc} SELECT i, 'pg_' || i FROM generate_series(1, 50) i;")
        apitap.transfer(PG_URL, sa_url, table=f"public.{t_pg_cdc}", mode="log_based")
        pg(f"INSERT INTO {t_pg_cdc} VALUES (51, 'ins51');"
           f"UPDATE {t_pg_cdc} SET val='upd25' WHERE id=25;"
           f"DELETE FROM {t_pg_cdc} WHERE id IN (1, 2);")
        apitap.transfer(PG_URL, sa_url, table=f"public.{t_pg_cdc}", mode="log_based")
        want_pg = [(int(a), b) for a, b in (l.split("|") for l in pg(f"SELECT id || '|' || val FROM {t_pg_cdc} ORDER BY id").splitlines())]
        got_pg = env["read_rows"](ns, t_pg_cdc)
        assert got_pg == want_pg, f"BigLake PG CDC mismatch: {len(got_pg)} vs {len(want_pg)}"
        print("  [GCP BigLake gs://] PG log_based CDC (bootstrap + I/U/D): OK (DuckDB Avro/Parquet exact)")

        # 7. MySQL log_based CDC over gs:// (mysnap + general binlog + TRUNCATE)
        my(f"CREATE TABLE `{t_my_cdc}` (id BIGINT PRIMARY KEY, val VARCHAR(64) NOT NULL);"
           f"INSERT INTO `{t_my_cdc}` VALUES (1,'m1'),(2,'m2'),(3,'m3'),(4,'m4');")
        apitap.transfer(MY_URL, sa_url, table=t_my_cdc, mode="log_based")
        my(f"INSERT INTO `{t_my_cdc}` VALUES (5,'m5'); UPDATE `{t_my_cdc}` SET val='m2_upd' WHERE id=2; DELETE FROM `{t_my_cdc}` WHERE id=3;")
        apitap.transfer(MY_URL, sa_url, table=t_my_cdc, mode="log_based")
        want_my = [(int(a), b) for a, b in (l.split("\t") for l in my(f"SELECT id, val FROM `{t_my_cdc}` ORDER BY id").splitlines())]
        got_my = env["read_rows"](ns, t_my_cdc)
        assert got_my == want_my, f"BigLake MySQL CDC (mysnap) mismatch: {got_my} vs {want_my}"

        os.environ["APITAP_MY_SNAP_CDC"] = "0"
        try:
            my(f"UPDATE `{t_my_cdc}` SET val='m4_binlog' WHERE id=4; DELETE FROM `{t_my_cdc}` WHERE id=1;")
            apitap.transfer(MY_URL, sa_url, table=t_my_cdc, mode="log_based")
            want_my = [(int(a), b) for a, b in (l.split("\t") for l in my(f"SELECT id, val FROM `{t_my_cdc}` ORDER BY id").splitlines())]
            got_my = env["read_rows"](ns, t_my_cdc)
            assert got_my == want_my, f"BigLake MySQL CDC (binlog) mismatch: {got_my} vs {want_my}"

            my(f"TRUNCATE TABLE `{t_my_cdc}`; INSERT INTO `{t_my_cdc}` VALUES (77,'trunc_gs');")
            apitap.transfer(MY_URL, sa_url, table=t_my_cdc, mode="log_based")
            got_my = env["read_rows"](ns, t_my_cdc)
            assert got_my == [(77, "trunc_gs")], f"BigLake MySQL TRUNCATE mismatch: {got_my}"
        finally:
            os.environ.pop("APITAP_MY_SNAP_CDC", None)
        print(f"  [GCP BigLake gs://] MySQL log_based CDC (mysnap + binlog + TRUNCATE): OK (vended={stats['vended_ok']})")
    finally:
        for t in (t_pg, t_pg_tok, t_pg_cdc):
            pg_drop_slots_for(t)
        my(f"DROP TABLE IF EXISTS `{t_my_cdc}`;")
        env["bl_srv"].shutdown()
        env["gcs_srv"].shutdown()
        env["tmpdir"].cleanup()


def run_red_probe():
    """Probe all 3 cloud URLs to verify an unpatched wheel (e.g. 0.69.11) fails RED on all 3."""
    arn = "arn:aws:s3tables:us-east-1:123456789012:bucket/my-table-bucket"
    arn_enc = urllib.parse.quote(arn, safe="")
    s3t_srv, s3t_port, _ = start_aws_gateway("s3tables", "us-east-1", arn_enc, True)
    glue_srv, glue_port, _ = start_aws_gateway("glue", "eu-west-1", "", False)
    bl = start_biglake_and_gcs_servers()
    t = "cloud_red_probe"
    failures = []
    try:
        pg_drop_slots_for(t)
        pg(f"CREATE TABLE {t} (id bigint PRIMARY KEY, val text); INSERT INTO {t} VALUES (1,'x');")
        cases = [
            ("AWS S3 Tables SigV4", (
                f"iceberg://127.0.0.1:{s3t_port}/red_s3t?base=iceberg&warehouse={arn_enc}"
                f"&auth=sigv4&signing_name=s3tables&signing_region=us-east-1"
                f"&access_key_id={CAT_AKID}&secret_access_key={CAT_SECRET}&session_token={CAT_TOKEN}&tls=0"
            )),
            ("AWS Glue SigV4", (
                f"iceberg://127.0.0.1:{glue_port}/red_glue?base=iceberg&warehouse=123456789012"
                f"&auth=sigv4&signing_name=glue&signing_region=eu-west-1"
                f"&access_key_id={CAT_AKID}&secret_access_key={CAT_SECRET}&session_token={CAT_TOKEN}&tls=0"
            )),
            ("GCP BigLake gs://", (
                f"iceberg://127.0.0.1:{bl['bl_port']}/org/analytics?base=iceberg/v1/restcatalog"
                f"&warehouse=gs%3A%2F%2F{bl['bucket']}&auth=gcp&credentials={urllib.parse.quote(bl['sa_path'], safe='')}"
                f"&endpoint={urllib.parse.quote('http://127.0.0.1:' + str(bl['gcs_port']), safe='')}"
                f"&access_delegation=vended-credentials&tls=0"
            )),
        ]
        for name, url in cases:
            try:
                apitap.transfer(PG_URL, url, table=f"public.{t}", mode="replace")
                print(f"  RED_PROBE {name}: UNEXPECTED_PASS")
            except Exception as e:
                msg = str(e).splitlines()[0][:200]
                print(f"  RED_PROBE {name}: RED ({type(e).__name__}: {msg})")
                failures.append(name)
    finally:
        icecat_drop("red_s3t", t)
        icecat_drop_ns("red_s3t")
        icecat_drop("red_glue", t)
        icecat_drop_ns("red_glue")
        pg_drop_slots_for(t)
        s3t_srv.shutdown()
        glue_srv.shutdown()
        bl["bl_srv"].shutdown()
        bl["gcs_srv"].shutdown()
        bl["tmpdir"].cleanup()
    if len(failures) == 3:
        print("RED_PROBE_SUMMARY: 3/3 FAILED RED as expected on unpatched wheel")
        sys.exit(1)
    sys.exit(0)


def serve_gateways(info_path):
    """Serve S3 Tables & Glue SigV4 vended-credentials gateways until SIGTERM."""
    arn = "arn:aws:s3tables:us-east-1:123456789012:bucket/my-table-bucket"
    arn_enc = urllib.parse.quote(arn, safe="")
    s3t_srv, s3t_port, s3t_stats = start_aws_gateway("s3tables", "us-east-1", arn_enc, True)
    glue_srv, glue_port, glue_stats = start_aws_gateway("glue", "eu-west-1", "", False)
    info = {
        "s3tables_port": s3t_port,
        "glue_port": glue_port,
        "s3tables_url": (
            f"iceberg://127.0.0.1:{s3t_port}/opt_a_s3t_1m?base=iceberg&warehouse={arn_enc}"
            f"&auth=sigv4&signing_name=s3tables&signing_region=us-east-1"
            f"&access_key_id={CAT_AKID}&secret_access_key={CAT_SECRET}&session_token={CAT_TOKEN}&tls=0"
        ),
        "glue_url": (
            f"iceberg://127.0.0.1:{glue_port}/opt_a_glue_1m?base=iceberg&warehouse=123456789012"
            f"&auth=sigv4&signing_name=glue&signing_region=eu-west-1"
            f"&access_key_id={CAT_AKID}&secret_access_key={CAT_SECRET}&session_token={CAT_TOKEN}&tls=0"
        ),
    }
    with open(info_path, "w") as f:
        json.dump(info, f)
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    stop.wait()
    print(f"GATEWAY_STATS s3tables={s3t_stats} glue={glue_stats}", flush=True)
    s3t_srv.shutdown()
    glue_srv.shutdown()


def test_serverless_adc_fargate_and_cloud_run():
    """Verify zero-static-key Serverless BYOC credentials end-to-end:
    1. AWS Fargate / ECS Task Role (`AWS_CONTAINER_CREDENTIALS_FULL_URI` +
       `AWS_CONTAINER_AUTHORIZATION_TOKEN`) with zero static AWS keys across
       both `iceberg://` (Glue SigV4) and direct `s3://` Parquet.
    2. Google Cloud Run Metadata Server (`GCE_METADATA_HOST`) with zero
       `?credentials=`, zero `GOOGLE_APPLICATION_CREDENTIALS`, zero `?token=`,
       and zero `?project=` across BigLake REST + direct `GcsConn` `gs://`.
    """
    # ── 1. AWS ECS / Fargate Task Role mock server ──────────────────────
    ecs_hits = {"glue": 0, "s3": 0}
    ecs_lock = threading.Lock()
    exp_iso = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() + 3600))

    class EcsHandler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):
            pass

        def do_GET(self):
            if self.headers.get("Authorization") != "ecs-task-secret":
                msg = b'{"message":"invalid authorization token"}'
                self.send_response(403)
                self.send_header("Content-Length", str(len(msg)))
                self.end_headers()
                self.wfile.write(msg)
                return
            if self.path == "/v2/credentials/glue-role":
                with ecs_lock:
                    ecs_hits["glue"] += 1
                doc = {
                    "AccessKeyId": CAT_AKID,
                    "SecretAccessKey": CAT_SECRET,
                    "Token": CAT_TOKEN,
                    "Expiration": exp_iso,
                }
            elif self.path == "/v2/credentials/s3-role":
                with ecs_lock:
                    ecs_hits["s3"] += 1
                doc = {
                    "AccessKeyId": MINIO_AKID,
                    "SecretAccessKey": MINIO_SECRET,
                    "Expiration": exp_iso,
                }
            else:
                self.send_response(404)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            body = json.dumps(doc).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    ecs_srv = ThreadingHTTPServer(("127.0.0.1", 0), EcsHandler)
    ecs_port = ecs_srv.server_address[1]
    threading.Thread(target=ecs_srv.serve_forever, daemon=True).start()

    # ── 2. Google Cloud Run Metadata Server mock ────────────────────────
    bl_env = start_biglake_and_gcs_servers(
        bucket="cloudrun-adc-bkt",
        project="cloudrun-meta-proj",
        vend_gcs_token=False,
    )
    gce_hits = {"token": 0, "project": 0}
    gce_lock = threading.Lock()

    class GceMetaHandler(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):
            pass

        def do_GET(self):
            if self.headers.get("Metadata-Flavor") != "Google":
                msg = b"missing Metadata-Flavor: Google"
                self.send_response(403)
                self.send_header("Content-Length", str(len(msg)))
                self.end_headers()
                self.wfile.write(msg)
                return
            if self.path == "/computeMetadata/v1/instance/service-accounts/default/token":
                with gce_lock:
                    gce_hits["token"] += 1
                body = json.dumps({
                    "access_token": bl_env["static_cat_tok"],
                    "expires_in": 3600,
                    "token_type": "Bearer",
                }).encode("utf-8")
                self.send_response(200)
                self.send_header("Metadata-Flavor", "Google")
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            elif self.path == "/computeMetadata/v1/project/project-id":
                with gce_lock:
                    gce_hits["project"] += 1
                body = bl_env["project"].encode("utf-8")
                self.send_response(200)
                self.send_header("Metadata-Flavor", "Google")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            else:
                self.send_response(404)
                self.send_header("Content-Length", "0")
                self.end_headers()

    gce_srv = ThreadingHTTPServer(("127.0.0.1", 0), GceMetaHandler)
    gce_port = gce_srv.server_address[1]
    threading.Thread(target=gce_srv.serve_forever, daemon=True).start()

    glue_srv, glue_port, glue_stats = start_aws_gateway("glue", "ap-southeast-2", "", use_storage_credentials=False)
    ns_adc = "adc_glue_ns"
    t_adc = "cloud_adc_pg"
    saved_env = {
        k: os.environ.get(k)
        for k in (
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
            "AWS_SESSION_TOKEN",
            "AWS_CONTAINER_CREDENTIALS_FULL_URI",
            "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
            "AWS_CONTAINER_AUTHORIZATION_TOKEN",
            "GOOGLE_APPLICATION_CREDENTIALS",
            "GOOGLE_CLOUD_PROJECT",
            "GCLOUD_PROJECT",
            "GCP_PROJECT",
            "GCE_METADATA_HOST",
        )
    }
    try:
        for k in saved_env:
            os.environ.pop(k, None)
        icecat_drop(ns_adc, t_adc)
        icecat_drop_ns(ns_adc)
        pg_drop_slots_for(t_adc)
        pg(f"CREATE TABLE {t_adc} (id bigint PRIMARY KEY, label text NOT NULL);"
           f"INSERT INTO {t_adc} SELECT i, 'adc_' || i FROM generate_series(1, 200) i;")

        # 2a. AWS Fargate Task Role -> AWS Glue Iceberg REST (ZERO keys in URL or env!)
        os.environ["AWS_CONTAINER_CREDENTIALS_FULL_URI"] = f"http://127.0.0.1:{ecs_port}/v2/credentials/glue-role"
        os.environ["AWS_CONTAINER_AUTHORIZATION_TOKEN"] = "ecs-task-secret"
        glue_zero_key_url = (
            f"iceberg://127.0.0.1:{glue_port}/{ns_adc}"
            f"?base=iceberg&warehouse=123456789012"
            f"&auth=sigv4&signing_name=glue&signing_region=ap-southeast-2&tls=0"
        )
        apitap.transfer(PG_URL, glue_zero_key_url, table=f"public.{t_adc}", mode="replace")
        got = duck_s3_scan(ns_adc, t_adc, "SELECT count(*), sum(id) FROM {T}")[0]
        assert got == (200, 200 * 201 // 2), f"ECS Task Role Glue mismatch: {got}"
        assert ecs_hits["glue"] >= 1 and glue_stats["sig_ok"] >= 4

        # 2b. AWS Fargate Task Role -> direct s3:// Parquet (ZERO keys in URL or env!)
        os.environ["AWS_CONTAINER_CREDENTIALS_FULL_URI"] = f"http://127.0.0.1:{ecs_port}/v2/credentials/s3-role"
        s3_zero_key_url = f"s3://apitap-bench/adc_s3_test?format=parquet&endpoint={urllib.parse.quote(MINIO_ENDPOINT, safe='')}&region=us-east-1"
        r_s3 = apitap.transfer(PG_URL, s3_zero_key_url, table=f"public.{t_adc}", mode="replace")
        assert r_s3.rows == 200, f"ECS Task Role S3 rows mismatch: {r_s3.rows}"
        assert ecs_hits["s3"] >= 1
        print(f"  [Serverless ADC - AWS Fargate ECS] zero-key Glue Iceberg + S3 Parquet: OK (ecs_hits={ecs_hits})")

        # 2c. Google Cloud Run Metadata Server -> BigLake Iceberg REST + direct GcsConn gs://
        #     (ZERO ?credentials=, ZERO GOOGLE_APPLICATION_CREDENTIALS, ZERO ?token=, ZERO ?project=!)
        os.environ["GCE_METADATA_HOST"] = f"127.0.0.1:{gce_port}"
        gcs_ep = urllib.parse.quote(f"http://127.0.0.1:{bl_env['gcs_port']}", safe="")
        bl_zero_key_url = (
            f"iceberg://127.0.0.1:{bl_env['bl_port']}/org/analytics"
            f"?base=iceberg/v1/restcatalog&warehouse=gs%3A%2F%2F{bl_env['bucket']}"
            f"&auth=gcp&endpoint={gcs_ep}"
            f"&access_delegation=vended-credentials&tls=0"
        )
        apitap.transfer(PG_URL, bl_zero_key_url, table=f"public.{t_adc}", mode="replace")
        rows = bl_env["read_rows"](("org", "analytics"), t_adc)
        assert len(rows) == 200 and sum(r[0] for r in rows) == 200 * 201 // 2, f"Cloud Run ADC BigLake mismatch: {len(rows)}"
        assert gce_hits["token"] >= 1 and gce_hits["project"] >= 1, f"expected metadata hits, got {gce_hits}"
        print(f"  [Serverless ADC - GCP Cloud Run] zero-key BigLake + gs:// Metadata Server ADC: OK (gce_hits={gce_hits})")
    finally:
        for k, v in saved_env.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        icecat_drop(ns_adc, t_adc)
        icecat_drop_ns(ns_adc)
        subprocess.run(
            ["docker", "exec", "apitap-bench-minio", "sh", "-c", "rm -rf /data/apitap-bench/adc_s3_test"],
            capture_output=True,
        )
        pg_drop_slots_for(t_adc)
        ecs_srv.shutdown()
        gce_srv.shutdown()
        glue_srv.shutdown()
        bl_env["bl_srv"].shutdown()
        bl_env["gcs_srv"].shutdown()
        bl_env["tmpdir"].cleanup()


def main():
    if len(sys.argv) >= 2 and sys.argv[1] == "--red-probe":
        run_red_probe()
        return
    if len(sys.argv) >= 3 and sys.argv[1] == "--serve-gateways":
        serve_gateways(sys.argv[2])
        return
    test_aws_s3tables()
    test_aws_glue()
    test_gcp_biglake_gcs()
    test_serverless_adc_fargate_and_cloud_run()
    print("✓ Cloud Iceberg catalogs (AWS S3 Tables, AWS Glue, GCP BigLake gs:// + Serverless ADC): ALL PASS")


if __name__ == "__main__":
    main()
