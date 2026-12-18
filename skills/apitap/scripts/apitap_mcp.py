#!/usr/bin/env python3
"""apitap-mcp — Official Model Context Protocol (MCP) Server & AI Harness CLI for apitap.

Zero external Python dependencies required to start the MCP server (uses Python 3.9+ stdlib;
connects to `apitap` when installed for live schema probes, previews, cross-DB `apitap.sql()`,
`_apitap_state` watermark inspection, and guarded `apitap.transfer()` runs).

Usage:
  # 1) Initialize workspace for Claude Code, Cursor, Codex, or Antigravity (dltHub-style):
  python3 apitap_mcp.py init --agent claude
  python3 apitap_mcp.py init --agent claude --global
  python3 apitap_mcp.py init --agent cursor
  python3 apitap_mcp.py init --agent all

  # 2) Register directly in Claude Code:
  claude mcp add apitap -- python3 /path/to/apitap_mcp.py

  # 3) Run stdio MCP server (invoked automatically by Claude Code / Cursor / Codex / Antigravity):
  python3 apitap_mcp.py [--allow-transfer]
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

SERVER_NAME = "apitap-mcp"
SERVER_VERSION = "0.69.11"
SUPPORTED_PROTOCOLS = ("2025-03-26", "2024-11-05")
SKILL_URL = "https://apitap.dev/ai/SKILL.md"
LLMS_URL = "https://apitap.dev/llms.txt"

SOURCES_SUPPORTED = ("postgres", "postgresql", "mysql", "clickhouse", "clickhouse+https", "gsheets", "github", "github+api")
DESTS_SUPPORTED = ("postgres", "postgresql", "mysql", "clickhouse", "clickhouse+https", "bigquery", "gcs", "s3", "iceberg")
MODES_BY_DEST = {
    "postgres": {"replace", "append", "merge", "log_based"},
    "postgresql": {"replace", "append", "merge", "log_based"},
    "mysql": {"replace", "append", "log_based"},
    "clickhouse": {"replace", "append", "log_based"},
    "clickhouse+https": {"replace", "append", "log_based"},
    "bigquery": {"replace", "append", "log_based"},
    "gcs": {"replace"},
    "s3": {"replace"},
    "iceberg": {"replace", "append", "merge", "log_based"},
}

TRANSFER_ALLOWED_KWARGS = {
    "src", "dst", "table", "tables", "schema", "dest_table", "parallel", "cursor",
    "chunk_bytes", "durable", "mode", "engine", "order_by", "on_cluster",
    "partition_by", "changelog", "slots",
}
READ_ALLOWED_KWARGS = {"src", "table", "cursor", "parallel", "columns", "where"}
SQL_ALLOWED_KWARGS = {"query", "sources", "dest", "table", "mode"}

HALLUCINATED_KWARG_HINTS = {
    "write_disposition": "Use `mode='replace' | 'append' | 'merge' | 'log_based'` (not dlt's `write_disposition`).",
    "primary_key": "apitap auto-detects the source/destination PRIMARY KEY; use `cursor='updated_at'` for watermark splitting or `order_by='id'` on ClickHouse.",
    "batch_size": "Use `chunk_bytes=4_194_304` (bytes per send, auto-sized by default), not `batch_size`.",
    "chunk_size": "Use `chunk_bytes=...` (bytes per send, auto-sized by default), not `chunk_size`.",
    "chunksize": "Use `chunk_bytes=...` (or `.batches()` on `apitap.read()`), not pandas `chunksize`.",
    "workers": "Use `parallel=N` (concurrent range pipes; auto-clamped to CPU & cgroup RAM by default), not `workers`.",
    "max_workers": "Use `parallel=N`, not `max_workers`.",
    "incremental": "Use `mode='append' | 'merge' | 'log_based'` with optional `cursor='col'`, not `incremental=`.",
    "credentials": "Embed credentials in `src` / `dst` URLs (e.g. `?credentials=/path/sa.json` or `access_key_id=...`), not a `credentials=` kwarg.",
    "dataset_name": "Specify the schema/dataset/namespace inside the `dst` URL path (e.g. `clickhouse://host:8123/analytics`, `bigquery://proj/dataset`, `iceberg://cat:8181/ns`).",
}

EMBEDDED_SKILL_MD = """---
name: apitap
description: >-
  Move tables, incremental deltas, and log_based CDC streams between Postgres,
  MySQL, MariaDB, ClickHouse, BigQuery, S3/MinIO/R2, GCS, Apache Iceberg (REST
  catalog), Google Sheets, and GitHub in one Python call inside bounded memory
  (256 MB / 0.5 vCPU), stream database tables zero-copy into Polars/Arrow/Parquet,
  or execute cross-database SQL joins and aggregations with apitap.sql().
  TRIGGER when: user imports `apitap`, mentions `apitap.transfer`, `apitap.read`,
  or `apitap.sql`, asks to replicate/sync/CDC tables between databases or into
  ClickHouse/Iceberg/BigQuery/S3/Parquet in Python with low memory, or wants to
  join tables across Postgres and MySQL without staging.
---

# apitap — Zero-Hallucination Cheatsheet (0.69.11)

1. Only 4 entry points exist: `apitap.transfer(...)`, `apitap.read(...)`, `apitap.sql(...)`, `apitap.request_stop()`.
2. NEVER invent dlt/Airbyte kwargs (`write_disposition`, `primary_key`, `batch_size`, `workers`, `incremental`, `credentials`).
3. Scope in `transfer()`: pass EXACTLY ONE of `table="t"`, `tables=["t1", "t2"]` (or `{"t1": "log_based", "t2": "replace"}`), or `schema="public"`.
4. ClickHouse URLs use HTTP/HTTPS port `8123` / `8443` (`clickhouse://user:pass@host:8123/db`), NEVER native TCP `9000`.
5. Off-loopback `mysql://` defaults to `ssl-mode=verify_identity` (add `?ssl-mode=disabled` for plaintext internal/Docker or `?ssl-mode=required` for self-signed).
6. Non-loopback `iceberg://` (e.g. Docker `iceberg://icecat:8181/ns`) defaults to HTTPS (add `&tls=0` for plaintext HTTP REST catalogs).
7. Percent-encode passwords: `urllib.parse.quote(pw, safe="")`.
8. `apitap.sql(query, *, sources, dest=None, table=None, mode=None)`: NEVER write `SELECT *`; join DB tables on integer keys; no `UNION`, window functions, or `OFFSET`.
9. Full references: https://apitap.dev/llms.txt and https://apitap.dev/llms-full.txt
"""


def redact_url(raw: str | None) -> str:
    """Scrub passwords and tokens from any connection URL or env reference."""
    if not raw:
        return ""
    s = str(raw).strip()
    if s.startswith("env:") or (s.startswith("$") and "://" not in s):
        return s
    s = re.sub(r"([?&](?:secret_access_key|token|password|session_token)=)[^&#\s]+", r"\1***", s, flags=re.I)
    if "://" not in s:
        return s
    scheme, rest = s.split("://", 1)
    slash_idx = len(rest)
    for sep in ("/", "?", "#"):
        idx = rest.find(sep)
        if idx != -1 and idx < slash_idx:
            slash_idx = idx
    authority, tail = rest[:slash_idx], rest[slash_idx:]
    if "@" in authority:
        userinfo, hostpart = authority.rsplit("@", 1)
        user = userinfo.split(":", 1)[0]
        return f"{scheme}://{user}:***@{hostpart}{tail}"
    return f"{scheme}://{authority}{tail}"


def redact_text(msg: str) -> str:
    """Scrub any accidental URL userinfo or secret query params inside error strings."""
    out = re.sub(r"([a-z][a-z0-9+.-]*://[^:/\s@]+):([^@\s/]+)@", r"\1:***@", str(msg))
    out = re.sub(r"([?&](?:secret_access_key|token|password|session_token)=)[^&#\s]+", r"\1***", out, flags=re.I)
    return out


def resolve_conn(spec: str) -> tuple[str, str]:
    """Resolve `env:VAR_NAME` or `$VAR_NAME` to real URL. Returns (real_url, python_expr)."""
    s = str(spec or "").strip()
    if not s:
        raise ValueError("Empty connection string. Pass a URL or 'env:ENV_VAR_NAME'.")
    env_name = None
    if s.startswith("env:"):
        env_name = s[4:].strip()
    elif s.startswith("${") and s.endswith("}"):
        env_name = s[2:-1].strip()
    elif s.startswith("$") and "://" not in s:
        env_name = s[1:].strip()
    if env_name:
        val = os.environ.get(env_name)
        if not val:
            raise ValueError(
                f"Environment variable {env_name!r} is not set in the MCP server environment. "
                f"Add {env_name} to your MCP config `env` block."
            )
        return val, f'os.environ["{env_name}"]'
    return s, repr(redact_url(s))


def scheme_of(url: str) -> str:
    if "://" not in url:
        return ""
    return url.split("://", 1)[0].lower().strip()


def is_loopback_host(host: str) -> bool:
    h = (host or "").strip("[]").lower()
    return h in ("localhost", "::1") or h.startswith("127.")


def check_url_pitfalls(raw_spec: str, role: str) -> tuple[list[str], list[str]]:
    """Return (errors, warnings) for a connection URL or env:VAR reference."""
    errors: list[str] = []
    warnings: list[str] = []
    s = str(raw_spec or "").strip()
    if not s:
        errors.append(f"Missing `{role}` connection URL.")
        return errors, warnings

    if s.startswith("env:") or (s.startswith("$") and "://" not in s):
        env_name = s[4:].strip() if s.startswith("env:") else s.lstrip("${").rstrip("}")
        val = os.environ.get(env_name)
        if not val:
            warnings.append(f"`{s}` will read `os.environ[{env_name!r}]` at runtime (currently unset in MCP env).")
            return errors, warnings
        s = val

    if "://" not in s:
        errors.append(f"`{role}` must be a URL with scheme (`postgres://`, `mysql://`, `clickhouse://`, `iceberg://`, `s3://`, etc.) or `env:VAR_NAME`.")
        return errors, warnings

    sch = scheme_of(s)
    allowed = SOURCES_SUPPORTED if role == "src" else DESTS_SUPPORTED
    if sch not in allowed:
        errors.append(f"Unsupported {role} scheme `{sch}://`. Supported {role} schemes: {', '.join(x + '://' for x in allowed)}.")
        return errors, warnings

    # Detect unencoded '@' in userinfo (multiple '@' before first '/' or '?')
    rest = s.split("://", 1)[1]
    cut = min([i for i in (rest.find("/"), rest.find("?"), rest.find("#")) if i != -1] or [len(rest)])
    authority = rest[:cut]
    if authority.count("@") > 1:
        errors.append(
            f"`{role}` URL contains multiple `@` characters in authority — password must be percent-encoded "
            f"with `urllib.parse.quote(password, safe='')`."
        )

    parsed = urllib.parse.urlsplit(s)
    host = parsed.hostname or ""
    port = parsed.port
    qs = urllib.parse.parse_qs(parsed.query)

    if sch in ("clickhouse", "clickhouse+https") and port == 9000:
        errors.append(
            f"`{role}` uses port `9000` (ClickHouse native TCP port used by dlt/clickhouse-driver). "
            f"`apitap` uses ClickHouse's HTTP/HTTPS RowBinary interface — use port `8123` (`clickhouse://`) "
            f"or `8443`/`443` (`clickhouse+https://`)."
        )

    if sch == "mysql" and host and not is_loopback_host(host) and "ssl-mode" not in qs:
        warnings.append(
            f"`{role}` MySQL host `{host}` is non-loopback and omits `ssl-mode=`. Since apitap 0.55.1, "
            f"non-loopback MySQL defaults to `ssl-mode=verify_identity`. Append `?ssl-mode=disabled` for "
            f"plaintext internal/Docker servers or `?ssl-mode=required` for self-signed TLS."
        )
    if sch == "mysql" and role == "src" and qs.get("ssl-mode", [""])[0] == "verify_ca":
        errors.append("MySQL source refuses `ssl-mode=verify_ca` by name; use `verify_identity`, `required`, or `disabled`.")
    if sch == "mysql" and role == "dst" and qs.get("ssl-mode", [""])[0] == "preferred":
        errors.append("MySQL destination refuses `ssl-mode=preferred` by name; use `required`, `verify_identity`, `verify_ca`, or `disabled`.")

    if sch in ("postgres", "postgresql") and qs.get("sslmode", [""])[0] == "verify-ca":
        errors.append("Postgres refuses `sslmode=verify-ca` by name; use `verify-full`, `require`, `prefer`, or `disable`.")

    if sch == "iceberg" and host and not is_loopback_host(host) and "tls" not in qs:
        warnings.append(
            f"Iceberg REST catalog host `{host}` is non-loopback and omits `tls=`. Named hosts (including Docker "
            f"services like `icecat:8181`) default to HTTPS — append `&tls=0` if the catalog speaks plain HTTP."
        )

    return errors, warnings


def validate_sql_text(query: str, sources: dict[str, Any] | None) -> tuple[list[str], list[str]]:
    errors: list[str] = []
    warnings: list[str] = []
    q = (query or "").strip()
    if not q:
        errors.append("`query` is empty.")
        return errors, warnings

    # Strip SQL string literals and line comments before structural regex checks
    stripped = re.sub(r"'([^']|'')*'", "''", q)
    stripped = re.sub(r"--[^\n]*", " ", stripped)

    if re.search(r"\bSELECT\s+\*", stripped, flags=re.I) or re.search(r"\.\s*\*", stripped):
        errors.append(
            "`apitap.sql()` refuses `SELECT *` (even inside CTEs/subqueries) so each source only serializes "
            "needed columns. List explicit column names: `SELECT col1, col2 FROM alias.table`."
        )
    if re.search(r"\bUNION\b", stripped, flags=re.I):
        errors.append(
            "`apitap.sql()` refuses `UNION` / `UNION ALL`. Run one `apitap.sql()` per branch and concatenate "
            "in Polars: `pl.concat([df1, df2])` (plus `.unique()` for `UNION`)."
        )
    if re.search(r"\bOFFSET\b|\bFETCH\s+(?:FIRST|NEXT)\b", stripped, flags=re.I):
        errors.append(
            "`apitap.sql()` refuses `OFFSET` / `FETCH`. Use `LIMIT (offset + limit)` and slice in Python: "
            "`.to_polars().slice(offset, limit)`."
        )
    if re.search(r"\bOVER\s*\(", stripped, flags=re.I):
        errors.append(
            "`apitap.sql()` refuses window functions (`OVER (...)`). Compute window expressions in Polars on "
            "the returned DataFrame."
        )
    if re.search(r"\b(?:RIGHT|FULL)\s+(?:OUTER\s+)?JOIN\b", stripped, flags=re.I):
        errors.append("`apitap.sql()` refuses `RIGHT JOIN` and `FULL OUTER JOIN` (swap table order and use `LEFT JOIN` grouped by preserved key, or join in Polars).")
    if re.search(r"\bWITH\s+RECURSIVE\b", stripped, flags=re.I):
        errors.append("`apitap.sql()` refuses `WITH RECURSIVE`.")

    if isinstance(sources, dict) and sources:
        used_aliases = set(re.findall(r"\b([a-zA-Z_][a-zA-Z0-9_]*)\.[a-zA-Z_][a-zA-Z0-9_]*", stripped))
        # Note: table aliases like `o.customer_id` also match alias.col, so we just verify at least one source alias appears
        if not any(a in stripped for a in sources):
            warnings.append(
                f"None of the `sources` keys ({', '.join(sources.keys())}) appear as `alias.table` in `query`."
            )
    else:
        errors.append("`sources` must be a non-empty dict mapping SQL alias -> connection URL (or `env:VAR`).")

    return errors, warnings


def validate_and_render(args: dict[str, Any]) -> dict[str, Any]:
    """Validate transfer / read / sql call parameters and emit clean Python code."""
    kind = str(args.get("kind") or "transfer").strip().lower()
    params = dict(args.get("params") or {})
    scheduled = bool(args.get("scheduled", False))
    errors: list[str] = []
    warnings: list[str] = []

    allowed_map = {
        "transfer": TRANSFER_ALLOWED_KWARGS,
        "read": READ_ALLOWED_KWARGS,
        "sql": SQL_ALLOWED_KWARGS,
    }
    if kind not in allowed_map:
        return {"valid": False, "errors": [f"Unknown `kind={kind!r}`: expected 'transfer', 'read', or 'sql'."], "warnings": [], "code": ""}

    for k in params:
        if k not in allowed_map[kind]:
            hint = HALLUCINATED_KWARG_HINTS.get(k, f"Allowed kwargs for `apitap.{kind}()`: {', '.join(sorted(allowed_map[kind]))}.")
            errors.append(f"Invalid argument `{k}` for `apitap.{kind}()`. {hint}")

    uses_env = False

    def expr_for(val: str) -> str:
        nonlocal uses_env
        s = str(val or "").strip()
        if s.startswith("env:"):
            uses_env = True
            return f'os.environ["{s[4:].strip()}"]'
        if s.startswith("$") and "://" not in s:
            uses_env = True
            return f'os.environ["{s.lstrip("${").rstrip("}")}"]'
        return repr(redact_url(s))

    code_lines = []

    if kind == "transfer":
        src = params.get("src", "")
        dst = params.get("dst", "")
        e1, w1 = check_url_pitfalls(src, "src")
        e2, w2 = check_url_pitfalls(dst, "dst")
        errors.extend(e1 + e2)
        warnings.extend(w1 + w2)

        scopes = [k for k in ("table", "tables", "schema") if params.get(k) is not None]
        if len(scopes) != 1:
            errors.append(f"Pass exactly ONE scope argument (`table`, `tables`, or `schema`); got {len(scopes)} ({scopes}).")
        if params.get("dest_table") is not None and params.get("table") is None:
            errors.append("`dest_table` is only valid with single-table `table=...` transfers.")

        mode = params.get("mode", "replace")
        if mode not in ("replace", "append", "merge", "log_based"):
            errors.append(f"Invalid `mode={mode!r}`: expected 'replace', 'append', 'merge', or 'log_based'.")

        # Resolve dst scheme even if env:VAR is set
        dst_real = os.environ.get(dst[4:].strip(), "") if str(dst).startswith("env:") else str(dst)
        dst_sch = scheme_of(dst_real)
        if dst_sch in MODES_BY_DEST and mode not in MODES_BY_DEST[dst_sch]:
            errors.append(
                f"Destination `{dst_sch}://` supports modes {sorted(MODES_BY_DEST[dst_sch])}, not `mode={mode!r}`"
                + (" (use `iceberg://` for incremental/merge/CDC on object storage)." if dst_sch in ("s3", "gcs") else ".")
            )
        if params.get("changelog") and dst_sch and dst_sch not in ("clickhouse", "clickhouse+https", "bigquery"):
            errors.append("`changelog=True` is supported only on analytical destinations (`clickhouse://`, `bigquery://`) with `mode='log_based'`.")
        if params.get("slots") is not None:
            src_real = os.environ.get(src[4:].strip(), "") if str(src).startswith("env:") else str(src)
            src_sch = scheme_of(src_real)
            if mode != "log_based" or params.get("tables") is None or (src_sch and src_sch not in ("postgres", "postgresql")):
                errors.append("`slots=` is only valid for multi-table (`tables=[...]`) `mode='log_based'` from a PostgreSQL source.")

        call_args = [f"    {expr_for(src)},", f"    {expr_for(dst)},"]
        for k in ("table", "tables", "schema", "dest_table", "mode", "cursor", "parallel", "chunk_bytes",
                  "durable", "engine", "order_by", "on_cluster", "partition_by", "changelog", "slots"):
            if k in params and params[k] is not None:
                if k == "mode" and params[k] == "replace" and "tables" in params and isinstance(params["tables"], dict):
                    continue
                if k == "durable" and params[k] is True:
                    continue
                if k == "changelog" and params[k] is False:
                    continue
                call_args.append(f"    {k}={params[k]!r},")

        if uses_env:
            code_lines.append("import os")
        code_lines.append("import apitap\n")
        if scheduled or mode == "log_based":
            code_lines.append("try:")
            code_lines.append("    report = apitap.transfer(")
            code_lines.extend("    " + ln for ln in call_args)
            code_lines.append("    )")
            code_lines.append('    print(f"{report.rows:,} rows in {report.elapsed_ms} ms ({report.parallel} pipes)")')
            code_lines.append("except apitap.LockedError:")
            code_lines.append('    print("Destination table locked by active run; skipping tick")')
        else:
            code_lines.append("report = apitap.transfer(")
            code_lines.extend(call_args)
            code_lines.append(")")
            code_lines.append('print(f"{report.rows:,} rows in {report.elapsed_ms} ms ({report.parallel} pipes)")')

    elif kind == "read":
        src = params.get("src", "")
        e1, w1 = check_url_pitfalls(src, "src")
        errors.extend(e1)
        warnings.extend(w1)
        src_real = os.environ.get(src[4:].strip(), "") if str(src).startswith("env:") else str(src)
        src_sch = scheme_of(src_real)
        if src_sch and src_sch not in ("postgres", "postgresql", "mysql"):
            errors.append(f"`apitap.read()` supports `postgres://` and `mysql://` sources today (got `{src_sch}://`).")
        if not params.get("table"):
            errors.append("`apitap.read()` requires `table='...'` (`query=` is not enabled yet; use `apitap.sql()` for SQL queries).")

        call_args = [expr_for(src), f"table={params.get('table')!r}"]
        for k in ("columns", "where", "cursor", "parallel"):
            if params.get(k) is not None:
                call_args.append(f"{k}={params[k]!r}")
        if uses_env:
            code_lines.append("import os")
        code_lines.append("import apitap")
        code_lines.append("import polars as pl\n")
        code_lines.append(f"lf = apitap.read({', '.join(call_args)}).lazy()")
        code_lines.append('df = lf.collect(engine="streaming")')
        code_lines.append("print(df)")

    elif kind == "sql":
        query = params.get("query", "")
        sources = params.get("sources") or {}
        e_sql, w_sql = validate_sql_text(query, sources)
        errors.extend(e_sql)
        warnings.extend(w_sql)
        if isinstance(sources, dict):
            for alias, u in sources.items():
                eu, wu = check_url_pitfalls(u, "src")
                errors.extend([f"[sources[{alias!r}]] {x}" for x in eu])
                warnings.extend([f"[sources[{alias!r}]] {x}" for x in wu])
        dest = params.get("dest")
        tbl = params.get("table")
        if (dest is None) != (tbl is None):
            errors.append("`apitap.sql()` requires `dest=` and `table=` to be passed together (or omit both).")
        if dest is not None:
            ed, wd = check_url_pitfalls(dest, "dst")
            errors.extend(ed)
            warnings.extend(wd)
        mode = params.get("mode")
        if mode not in (None, "replace", "log_based"):
            errors.append(f"Invalid `sql(mode={mode!r})`: expected None, 'replace', or 'log_based'.")
        if mode == "log_based" and dest is None:
            errors.append("`apitap.sql(mode='log_based')` requires `dest=` and `table=`.")

        src_items = [f"    {alias!r}: {expr_for(u)}," for alias, u in (sources.items() if isinstance(sources, dict) else [])]
        if uses_env:
            code_lines.append("import os")
        code_lines.append("import apitap\n")
        code_lines.append("SOURCES = {")
        code_lines.extend(src_items)
        code_lines.append("}\n")
        extra = ""
        if dest is not None:
            extra += f", dest={expr_for(dest)}, table={tbl!r}"
        if mode is not None:
            extra += f", mode={mode!r}"
        suffix = "" if dest is not None else ".to_polars()"
        code_lines.append(f'res = apitap.sql("""\n{query.strip()}\n""", sources=SOURCES{extra}){suffix}')
        code_lines.append("print(res)")

    return {
        "valid": len(errors) == 0,
        "errors": errors,
        "warnings": warnings,
        "code": "\n".join(code_lines),
    }


def tool_capabilities() -> dict[str, Any]:
    ap_ver = None
    mem_limit = None
    ap_file = None
    try:
        import apitap  # type: ignore
        ap_ver = getattr(apitap, "__version__", "unknown")
        ap_file = getattr(apitap, "__file__", None)
        if hasattr(apitap, "_mem_limit_bytes"):
            mem_limit = apitap._mem_limit_bytes()
    except Exception:
        pass
    return {
        "apitap_installed": ap_ver is not None,
        "apitap_version": ap_ver,
        "apitap_module": ap_file,
        "latest_reference_version": SERVER_VERSION,
        "cgroup_mem_limit_bytes": mem_limit,
        "transfer_Execution_enabled": ALLOW_TRANSFER,
        "sources": list(SOURCES_SUPPORTED),
        "destinations": {k: sorted(v) for k, v in MODES_BY_DEST.items()},
        "allowed_kwargs": {
            "transfer": sorted(TRANSFER_ALLOWED_KWARGS),
            "read": sorted(READ_ALLOWED_KWARGS),
            "sql": sorted(SQL_ALLOWED_KWARGS),
        },
        "llms_txt": LLMS_URL,
    }


def tool_inspect_source(args: dict[str, Any]) -> dict[str, Any]:
    real_url, _ = resolve_conn(args.get("src", ""))
    table = args.get("table")
    schema = args.get("schema")
    sch = scheme_of(real_url)

    if table:
        # Try apitap's native Rust schema probe first (requires zero Python DB drivers!)
        try:
            from apitap._apitap import read_schema as _read_schema  # type: ignore
            cols = _read_schema(real_url, str(table))
            return {
                "source": redact_url(real_url),
                "table": table,
                "probed_via": "apitap._apitap.read_schema",
                "columns": [{"name": n, "apitap_type": t, "nullable": bool(null)} for (n, t, null) in cols],
            }
        except Exception as e_ap:
            ap_err = redact_text(str(e_ap))
        else:
            ap_err = ""
    else:
        ap_err = ""

    parsed = urllib.parse.urlsplit(real_url)
    if sch in ("postgres", "postgresql"):
        try:
            import psycopg2  # type: ignore
        except ImportError:
            raise RuntimeError(
                "Listing Postgres tables without `table=` needs `psycopg2-binary` (`pip install psycopg2-binary`), "
                "or pass `table='public.my_table'` to probe directly with apitap's built-in Rust wire probe."
                + (f" (probe error: {ap_err})" if ap_err else "")
            )
        conn = psycopg2.connect(real_url)
        try:
            with conn.cursor() as cur:
                ns = schema or "public"
                if table:
                    tname = table.split(".", 1)[-1]
                    tns = table.split(".", 1)[0] if "." in table else ns
                    cur.execute(
                        "SELECT column_name, data_type, is_nullable FROM information_schema.columns "
                        "WHERE table_schema=%s AND table_name=%s ORDER BY ordinal_position",
                        (tns, tname),
                    )
                    return {
                        "source": redact_url(real_url),
                        "table": f"{tns}.{tname}",
                        "columns": [{"name": r[0], "type": r[1], "nullable": r[2] == "YES"} for r in cur.fetchall()],
                    }
                cur.execute(
                    "SELECT c.relname, GREATEST(c.reltuples::bigint, 0) "
                    "FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
                    "WHERE n.nspname = %s AND c.relkind IN ('r','p','m') "
                    "AND c.relname NOT LIKE '%%__apitap_staging' AND c.relname <> '_apitap_state' "
                    "ORDER BY c.relname LIMIT 500",
                    (ns,),
                )
                return {
                    "source": redact_url(real_url),
                    "schema": ns,
                    "tables": [{"table": f"{ns}.{r[0]}", "approx_rows": int(r[1])} for r in cur.fetchall()],
                }
        finally:
            conn.close()

    if sch == "mysql":
        try:
            import pymysql  # type: ignore
        except ImportError:
            raise RuntimeError(
                "Listing MySQL tables without `table=` needs `pymysql` (`pip install pymysql`), "
                "or pass `table='my_table'` to probe directly with apitap's built-in Rust wire probe."
                + (f" (probe error: {ap_err})" if ap_err else "")
            )
        dbname = (parsed.path or "/").lstrip("/") or schema
        qs = urllib.parse.parse_qs(parsed.query)
        ssl_mode = qs.get("ssl-mode", [None])[0]
        ssl_kw = {"ssl": {}} if (ssl_mode in ("required", "verify_identity") or (ssl_mode is None and not is_loopback_host(parsed.hostname or ""))) else {}
        conn = pymysql.connect(
            host=parsed.hostname or "127.0.0.1",
            port=parsed.port or 3306,
            user=urllib.parse.unquote(parsed.username or ""),
            password=urllib.parse.unquote(parsed.password or ""),
            database=dbname,
            connect_timeout=10,
            **ssl_kw,
        )
        try:
            with conn.cursor() as cur:
                if table:
                    tname = table.split(".", 1)[-1]
                    cur.execute(
                        "SELECT CAST(COLUMN_NAME AS CHAR), CAST(COLUMN_TYPE AS CHAR), CAST(IS_NULLABLE AS CHAR), CAST(COLUMN_KEY AS CHAR) "
                        "FROM information_schema.columns WHERE table_schema=%s AND table_name=%s ORDER BY ordinal_position",
                        (dbname, tname),
                    )
                    return {
                        "source": redact_url(real_url),
                        "table": tname,
                        "columns": [{"name": r[0], "type": r[1], "nullable": r[2] == "YES", "key": r[3]} for r in cur.fetchall()],
                    }
                cur.execute(
                    "SELECT CAST(TABLE_NAME AS CHAR), COALESCE(TABLE_ROWS, 0) FROM information_schema.tables "
                    "WHERE table_schema=%s AND table_type='BASE TABLE' ORDER BY TABLE_NAME LIMIT 500",
                    (dbname,),
                )
                return {
                    "source": redact_url(real_url),
                    "schema": dbname,
                    "tables": [{"table": r[0], "approx_rows": int(r[1])} for r in cur.fetchall()],
                }
        finally:
            conn.close()

    if sch in ("clickhouse", "clickhouse+https"):
        return _ch_inspect(real_url, table=table, database=schema)

    if ap_err:
        raise RuntimeError(ap_err)
    raise ValueError(f"`apitap_inspect_source` supports `postgres://`, `mysql://`, and `clickhouse://` URLs (got `{sch}://`).")


def _ch_http_query(real_url: str, sql: str) -> dict[str, Any]:
    parsed = urllib.parse.urlsplit(real_url)
    proto = "https" if scheme_of(real_url) == "clickhouse+https" or parsed.port in (443, 8443) else "http"
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or (8443 if proto == "https" else 8123)
    db = (parsed.path or "/default").lstrip("/") or "default"
    q = urllib.parse.urlencode({"database": db, "default_format": "JSONCompact"})
    endpoint = f"{proto}://{host}:{port}/?{q}"
    headers = {"Content-Type": "text/plain; charset=utf-8"}
    if parsed.username:
        headers["X-ClickHouse-User"] = urllib.parse.unquote(parsed.username)
    if parsed.password is not None:
        headers["X-ClickHouse-Key"] = urllib.parse.unquote(parsed.password)
    req = urllib.request.Request(endpoint, data=sql.encode("utf-8"), headers=headers, method="POST")
    with urllib.request.urlopen(req, timeout=15) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _ch_inspect(real_url: str, table: str | None = None, database: str | None = None) -> dict[str, Any]:
    parsed = urllib.parse.urlsplit(real_url)
    db = database or (parsed.path or "/default").lstrip("/") or "default"
    safe_db = db.replace("'", "''")
    if table:
        safe_tbl = table.split(".", 1)[-1].replace("'", "''")
        res = _ch_http_query(
            real_url,
            f"SELECT name, type, is_in_primary_key FROM system.columns WHERE database='{safe_db}' AND table='{safe_tbl}' ORDER BY position",
        )
        return {
            "source": redact_url(real_url),
            "database": db,
            "table": table,
            "columns": [{"name": r[0], "type": r[1], "primary_key": bool(r[2])} for r in res.get("data", [])],
        }
    res = _ch_http_query(
        real_url,
        f"SELECT name, engine, coalesce(total_rows, 0) FROM system.tables WHERE database='{safe_db}' ORDER BY name LIMIT 500",
    )
    return {
        "source": redact_url(real_url),
        "database": db,
        "tables": [{"table": r[0], "engine": r[1], "rows": int(r[2])} for r in res.get("data", [])],
    }


def _stream_to_rows(stream_obj: Any, max_rows: int) -> tuple[list[dict[str, str]], list[list[Any]], int, bool]:
    """Read up to max_rows from an apitap Reader or SqlResult via Polars or PyArrow."""
    try:
        import pyarrow as pa  # type: ignore
        reader = pa.RecordBatchReader.from_stream(stream_obj)
        cols = [{"name": f.name, "type": str(f.type)} for f in reader.schema]
        rows: list[list[Any]] = []
        total_seen = 0
        truncated = False
        for batch in reader:
            n = batch.num_rows
            total_seen += n
            if len(rows) < max_rows:
                take = min(n, max_rows - len(rows))
                sliced = batch.slice(0, take).to_pydict()
                names = [c["name"] for c in cols]
                for i in range(take):
                    rows.append([_json_safe(sliced[nm][i]) for nm in names])
            else:
                truncated = True
                break
        if total_seen > max_rows:
            truncated = True
        return cols, rows, total_seen, truncated
    except ImportError:
        pass

    df = stream_obj.to_polars()
    cols = [{"name": n, "type": str(t)} for n, t in zip(df.columns, df.dtypes)]
    rows = [[_json_safe(v) for v in r] for r in df.head(max_rows).iter_rows()]
    return cols, rows, int(df.height), bool(df.height > max_rows)


def _json_safe(v: Any) -> Any:
    if v is None or isinstance(v, (bool, int, str)):
        return v
    if isinstance(v, float):
        return v if v == v and abs(v) != float("inf") else str(v)
    return str(v)


def tool_preview_table(args: dict[str, Any]) -> dict[str, Any]:
    import apitap  # type: ignore

    real_url, _ = resolve_conn(args.get("src", ""))
    table = str(args.get("table") or "").strip()
    if not table:
        raise ValueError("`table` is required.")
    max_rows = max(1, min(int(args.get("max_rows") or 10), 100))
    columns = args.get("columns")
    where = args.get("where")
    t0 = time.perf_counter()
    reader = apitap.read(real_url, table=table, columns=columns, where=where, parallel=1)
    cols, rows, seen, truncated = _stream_to_rows(reader, max_rows)
    return {
        "source": redact_url(real_url),
        "table": table,
        "columns": cols,
        "rows_returned": len(rows),
        "truncated": truncated,
        "elapsed_ms": int((time.perf_counter() - t0) * 1000),
        "data": rows,
    }


def tool_run_sql(args: dict[str, Any]) -> dict[str, Any]:
    import apitap  # type: ignore

    query = str(args.get("query") or "").strip()
    raw_sources = args.get("sources") or {}
    v = validate_and_render({"kind": "sql", "params": {"query": query, "sources": raw_sources}})
    if not v["valid"]:
        raise ValueError("; ".join(v["errors"]))

    resolved = {alias: resolve_conn(spec)[0] for alias, spec in raw_sources.items()}
    max_rows = max(1, min(int(args.get("max_rows") or 50), 200))
    t0 = time.perf_counter()
    res = apitap.sql(query, sources=resolved)
    cols, rows, total, truncated = _stream_to_rows(res, max_rows)
    return {
        "apitap_version": apitap.__version__,
        "sources": {k: redact_url(u) for k, u in resolved.items()},
        "elapsed_ms": int((time.perf_counter() - t0) * 1000),
        "columns": cols,
        "rows_returned": len(rows),
        "total_rows_seen": total,
        "truncated": truncated,
        "data": rows,
        "code": v["code"],
    }


def tool_inspect_state(args: dict[str, Any]) -> dict[str, Any]:
    real_url, _ = resolve_conn(args.get("dst", ""))
    sch = scheme_of(real_url)

    if sch in ("clickhouse", "clickhouse+https"):
        exists_res = _ch_http_query(real_url, "EXISTS TABLE _apitap_state")
        exists_flag = int((exists_res.get("data") or [[0]])[0][0])
        if not exists_flag:
            return {
                "destination": redact_url(real_url),
                "entries": [],
                "note": "No `_apitap_state` table exists yet in this ClickHouse database (no incremental or log_based runs recorded).",
            }
        res = _ch_http_query(real_url, "SELECT * FROM _apitap_state LIMIT 200")
        cols = [m["name"] for m in res.get("meta", [])]
        return {
            "destination": redact_url(real_url),
            "columns": cols,
            "entries": [dict(zip(cols, r)) for r in res.get("data", [])],
        }

    if sch in ("postgres", "postgresql", "mysql"):
        import apitap  # type: ignore
        try:
            from apitap._apitap import read_schema as _read_schema  # type: ignore
            cols_meta = [c[0] for c in _read_schema(real_url, "_apitap_state")]
        except Exception as e:
            return {"destination": redact_url(real_url), "entries": [], "note": f"`_apitap_state` not found or unreadable: {redact_text(str(e))}"}
        reader = apitap.read(real_url, table="_apitap_state", parallel=1)
        cols, rows, _, _ = _stream_to_rows(reader, 200)
        names = [c["name"] for c in cols] or cols_meta
        return {
            "destination": redact_url(real_url),
            "columns": names,
            "entries": [dict(zip(names, r)) for r in rows],
        }

    raise ValueError(f"`apitap_inspect_state` supports ClickHouse, Postgres, and MySQL destinations (got `{sch}://`). On Iceberg, watermarks live in table snapshot properties (`apitap.watermark.*`).")


def tool_run_transfer(args: dict[str, Any]) -> dict[str, Any]:
    params = {k: v for k, v in args.items() if k != "dry_run"}
    dry_run = bool(args.get("dry_run", not ALLOW_TRANSFER))
    v = validate_and_render({"kind": "transfer", "params": params})
    if not v["valid"]:
        return {"executed": False, "valid": False, "errors": v["errors"], "warnings": v["warnings"], "code": v["code"]}

    if dry_run or not ALLOW_TRANSFER:
        note = (
            "Dry-run completed (validated arguments and generated code). "
            + ("Pass `dry_run=false` to execute." if ALLOW_TRANSFER else "Real transfer execution is disabled by default; launch `apitap_mcp.py --allow-transfer` or set `APITAP_MCP_ALLOW_TRANSFER=1` to enable live transfers.")
        )
        return {"executed": False, "valid": True, "note": note, "warnings": v["warnings"], "code": v["code"]}

    import apitap  # type: ignore

    real_src, _ = resolve_conn(params["src"])
    real_dst, _ = resolve_conn(params["dst"])
    kw = {k: val for k, val in params.items() if k not in ("src", "dst") and val is not None}
    rep = apitap.transfer(real_src, real_dst, **kw)
    tables_out = None
    if rep.tables:
        tables_out = [
            {"table": t.table, "rows": t.rows, "elapsed_ms": t.elapsed_ms, "parallel": t.parallel, "error": t.error}
            for t in rep.tables
        ]
    return {
        "executed": True,
        "apitap_version": apitap.__version__,
        "source": redact_url(real_src),
        "destination": redact_url(real_dst),
        "rows": rep.rows,
        "elapsed_ms": rep.elapsed_ms,
        "parallel": rep.parallel,
        "tables": tables_out,
        "warnings": v["warnings"],
        "code": v["code"],
    }


TOOLS_SPEC = [
    {
        "name": "apitap_capabilities",
        "description": "Report installed apitap version, cgroup RAM budget, supported 6x7 source/destination URL schemes, modes, and exact allowed Python kwargs.",
        "inputSchema": {"type": "object", "properties": {}, "additionalProperties": False},
    },
    {
        "name": "apitap_validate_call",
        "description": "Validate an apitap.transfer(), apitap.read(), or apitap.sql() call offline before running or showing code. Catches hallucinated dlt/Airbyte kwargs, ClickHouse port 9000 vs 8123 traps, MySQL/Iceberg TLS pitfalls, and apitap.sql() refused constructs (SELECT *, UNION, OFFSET), returning idiomatic Python code.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "kind": {"type": "string", "enum": ["transfer", "read", "sql"], "description": "Which apitap API to validate."},
                "params": {"type": "object", "description": "Keyword arguments for apitap.transfer / read / sql (`src`, `dst`, `sources` may use `env:VAR_NAME`)."},
                "scheduled": {"type": "boolean", "description": "Wrap generated transfer() code in try/except apitap.LockedError for cron/Airflow."},
            },
            "required": ["kind", "params"],
        },
    },
    {
        "name": "apitap_inspect_source",
        "description": "List tables in a Postgres, MySQL, or ClickHouse database, or probe a specific table's exact column names and types (supports `env:VAR_NAME` so credentials stay out of chat).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "src": {"type": "string", "description": "Connection URL or `env:VAR_NAME` (e.g. `env:PG_SRC_URL`)."},
                "table": {"type": "string", "description": "Optional table name (e.g. `public.orders`) to probe exact columns and types."},
                "schema": {"type": "string", "description": "Optional schema/database name when listing tables (default `public` on Postgres)."},
            },
            "required": ["src"],
        },
    },
    {
        "name": "apitap_preview_table",
        "description": "Stream up to 100 sample rows from a Postgres or MySQL table in bounded memory via apitap.read().",
        "inputSchema": {
            "type": "object",
            "properties": {
                "src": {"type": "string", "description": "Postgres or MySQL URL or `env:VAR_NAME`."},
                "table": {"type": "string", "description": "Table name (e.g. `public.orders`)."},
                "columns": {"type": "array", "items": {"type": "string"}, "description": "Optional subset of columns to project."},
                "where": {"type": "string", "description": "Optional single SQL predicate expression pushed to the server."},
                "max_rows": {"type": "integer", "description": "Max rows to return (1..100, default 10)."},
            },
            "required": ["src", "table"],
        },
    },
    {
        "name": "apitap_run_sql",
        "description": "Execute a cross-database analytical SQL query across Postgres, MySQL, MariaDB, Sheets, or GitHub sources via apitap.sql() in bounded memory.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": "SQL statement referencing `alias.table` with explicit column names (no SELECT *)."},
                "sources": {"type": "object", "additionalProperties": {"type": "string"}, "description": "Map of SQL alias -> connection URL or `env:VAR_NAME`."},
                "max_rows": {"type": "integer", "description": "Maximum result rows to return (1..200, default 50)."},
            },
            "required": ["query", "sources"],
        },
    },
    {
        "name": "apitap_inspect_state",
        "description": "Read `_apitap_state` incremental and log_based CDC watermarks on a ClickHouse, Postgres, or MySQL destination.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "dst": {"type": "string", "description": "Destination connection URL or `env:VAR_NAME`."},
            },
            "required": ["dst"],
        },
    },
    {
        "name": "apitap_run_transfer",
        "description": "Validate (and when enabled via --allow-transfer / APITAP_MCP_ALLOW_TRANSFER=1, execute) an apitap.transfer() pipeline.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "src": {"type": "string", "description": "Source URL or `env:VAR_NAME`."},
                "dst": {"type": "string", "description": "Destination URL or `env:VAR_NAME`."},
                "table": {"type": "string"},
                "tables": {"oneOf": [{"type": "array", "items": {"type": "string"}}, {"type": "object", "additionalProperties": {"type": "string"}}]},
                "schema": {"type": "string"},
                "dest_table": {"type": "string"},
                "mode": {"type": "string", "enum": ["replace", "append", "merge", "log_based"]},
                "cursor": {"type": "string"},
                "parallel": {"type": "integer"},
                "engine": {"type": "string"},
                "order_by": {"oneOf": [{"type": "string"}, {"type": "object", "additionalProperties": {"type": "string"}}]},
                "on_cluster": {"type": "string"},
                "partition_by": {"oneOf": [{"type": "string"}, {"type": "object", "additionalProperties": {"type": "string"}}]},
                "changelog": {"type": "boolean"},
                "slots": {"oneOf": [{"type": "integer"}, {"type": "string"}]},
                "durable": {"type": "boolean"},
                "dry_run": {"type": "boolean", "description": "Default true unless transfer execution is enabled and dry_run=false is passed."},
            },
            "required": ["src", "dst"],
        },
    },
]

TOOL_HANDLERS = {
    "apitap_capabilities": lambda _a: tool_capabilities(),
    "apitap_validate_call": validate_and_render,
    "apitap_inspect_source": tool_inspect_source,
    "apitap_preview_table": tool_preview_table,
    "apitap_run_sql": tool_run_sql,
    "apitap_inspect_state": tool_inspect_state,
    "apitap_run_transfer": tool_run_transfer,
}


def handle_rpc(msg: dict[str, Any]) -> dict[str, Any] | None:
    method = msg.get("method", "")
    req_id = msg.get("id")
    params = msg.get("params") or {}

    # Notifications have no `id` and expect no response
    if req_id is None:
        return None

    def ok(result: Any) -> dict[str, Any]:
        return {"jsonrpc": "2.0", "id": req_id, "result": result}

    def err(code: int, message: str) -> dict[str, Any]:
        return {"jsonrpc": "2.0", "id": req_id, "error": {"code": code, "message": redact_text(message)}}

    if method == "initialize":
        client_proto = str(params.get("protocolVersion") or SUPPORTED_PROTOCOLS[0])
        proto = client_proto if client_proto in SUPPORTED_PROTOCOLS else SUPPORTED_PROTOCOLS[0]
        return ok({
            "protocolVersion": proto,
            "capabilities": {
                "tools": {},
                "resources": {},
                "prompts": {},
            },
            "serverInfo": {"name": SERVER_NAME, "version": SERVER_VERSION},
            "instructions": (
                "Use `apitap_validate_call` before presenting `apitap.transfer()`, `apitap.read()`, or `apitap.sql()` code. "
                "Prefer `env:VAR_NAME` references when calling `apitap_inspect_source`, `apitap_preview_table`, `apitap_run_sql`, "
                "or `apitap_inspect_state` so database credentials never appear in chat."
            ),
        })

    if method == "ping":
        return ok({})

    if method == "tools/list":
        return ok({"tools": TOOLS_SPEC})

    if method == "tools/call":
        name = params.get("name")
        t_args = params.get("arguments") or {}
        fn = TOOL_HANDLERS.get(name)
        if fn is None:
            return err(-32601, f"Unknown tool: {name!r}")
        try:
            payload = fn(t_args)
            return ok({
                "content": [{"type": "text", "text": json.dumps(payload, indent=2, default=str)}],
                "isError": False,
            })
        except Exception as exc:
            return ok({
                "content": [{"type": "text", "text": json.dumps({"error": type(exc).__name__, "detail": redact_text(str(exc))}, indent=2)}],
                "isError": True,
            })

    if method == "resources/list":
        return ok({
            "resources": [
                {
                    "uri": "apitap://docs/skill",
                    "name": "apitap 0.69.11 Zero-Hallucination Cheatsheet",
                    "description": "Exact signatures, URL schemes, port/TLS pitfalls, and SQL rules for apitap 0.69.11.",
                    "mimeType": "text/markdown",
                }
            ]
        })

    if method == "resources/read":
        uri = params.get("uri")
        if uri == "apitap://docs/skill":
            return ok({"contents": [{"uri": uri, "mimeType": "text/markdown", "text": EMBEDDED_SKILL_MD}]})
        return err(-32602, f"Unknown resource URI: {uri!r}")

    if method == "prompts/list":
        return ok({
            "prompts": [
                {
                    "name": "apitap-cdc-pipeline",
                    "description": "Design a zero-daemon log_based CDC pipeline from Postgres or MySQL into ClickHouse, Iceberg, BigQuery, or Postgres.",
                    "arguments": [
                        {"name": "source_kind", "description": "postgres or mysql", "required": True},
                        {"name": "dest_kind", "description": "clickhouse, iceberg, bigquery, or postgres", "required": True},
                    ],
                },
                {
                    "name": "apitap-cross-db-sql",
                    "description": "Write and validate a bounded-memory cross-database SQL query with apitap.sql().",
                    "arguments": [
                        {"name": "question", "description": "Analytical question across databases", "required": True},
                    ],
                },
            ]
        })

    if method == "prompts/get":
        pname = params.get("name")
        pargs = params.get("arguments") or {}
        if pname == "apitap-cdc-pipeline":
            sk = pargs.get("source_kind", "postgres")
            dk = pargs.get("dest_kind", "clickhouse")
            txt = (
                f"Build a production `apitap.transfer(..., mode='log_based')` batch CDC pipeline from `{sk}` to `{dk}`.\n"
                f"Follow these rules:\n{EMBEDDED_SKILL_MD}\n"
                f"Call `apitap_validate_call` with `scheduled=true` to verify your code before returning it."
            )
            return ok({"description": f"apitap CDC {sk} -> {dk}", "messages": [{"role": "user", "content": {"type": "text", "text": txt}}]})
        if pname == "apitap-cross-db-sql":
            q = pargs.get("question", "")
            txt = (
                f"Answer this cross-database question using `apitap.sql()`:\n{q}\n\n"
                f"Remember: NO `SELECT *`, join DB tables on integer keys, and validate via `apitap_validate_call` (`kind='sql'`)."
            )
            return ok({"description": "apitap.sql() query", "messages": [{"role": "user", "content": {"type": "text", "text": txt}}]})
        return err(-32602, f"Unknown prompt: {pname!r}")

    return err(-32601, f"Method not found: {method}")


def serve_stdio() -> None:
    """Serve MCP over stdin/stdout, supporting both JSONL and Content-Length framing."""
    stdin = sys.stdin.buffer
    stdout = sys.stdout.buffer

    while True:
        first_line = stdin.readline()
        if not first_line:
            break
        stripped = first_line.strip()
        if not stripped:
            continue

        use_headers = False
        if stripped.lower().startswith(b"content-length:"):
            use_headers = True
            length = int(stripped.split(b":", 1)[1].strip())
            while True:
                hdr = stdin.readline()
                if not hdr or hdr in (b"\r\n", b"\n"):
                    break
            raw_body = stdin.read(length)
            if not raw_body:
                break
        else:
            raw_body = stripped

        try:
            msg = json.loads(raw_body.decode("utf-8"))
        except Exception as exc:
            resp = {"jsonrpc": "2.0", "id": None, "error": {"code": -32700, "message": f"Parse error: {exc}"}}
        else:
            if isinstance(msg, list):
                resps = [r for item in msg if (r := handle_rpc(item)) is not None]
                resp = resps if resps else None
            else:
                resp = handle_rpc(msg)

        if resp is not None:
            out_bytes = json.dumps(resp, separators=(",", ":")).encode("utf-8")
            if use_headers:
                stdout.write(f"Content-Length: {len(out_bytes)}\r\n\r\n".encode("ascii") + out_bytes)
            else:
                stdout.write(out_bytes + b"\n")
            stdout.flush()


def _fetch_full_skill() -> str:
    local_candidates = [
        Path(__file__).resolve().parent / "SKILL.md",
        Path(__file__).resolve().parent.parent / "SKILL.md",
        Path.home() / ".agents" / "skills" / "apitap" / "SKILL.md",
    ]
    for p in local_candidates:
        if p.exists():
            return p.read_text(encoding="utf-8")
    try:
        req = urllib.request.Request(SKILL_URL, headers={"User-Agent": "Mozilla/5.0 (apitap-mcp)"})
        with urllib.request.urlopen(req, timeout=8) as resp:
            txt = resp.read().decode("utf-8")
            if "name: apitap" in txt:
                return txt
    except Exception:
        pass
    return EMBEDDED_SKILL_MD


def _merge_mcp_json(path: Path, script_path: Path, allow_transfer: bool) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    data: dict[str, Any] = {}
    if path.exists():
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            data = {}
    servers = data.setdefault("mcpServers", {})
    args_list = [str(script_path)] + (["--allow-transfer"] if allow_transfer else [])
    servers["apitap"] = {
        "command": sys.executable or "python3",
        "args": args_list,
        "env": {
            "APITAP_MCP_ALLOW_TRANSFER": "1" if allow_transfer else "0",
        },
    }
    path.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")


def cmd_init(agent: str, install_global: bool, allow_transfer: bool, global_only: bool = False) -> int:
    if agent == "agy":
        agent = "antigravity"
    cwd = Path.cwd()
    script_path = Path(__file__).resolve()
    skill_md = _fetch_full_skill()
    targets = {"claude", "gemini", "antigravity", "cursor", "codex"} if agent == "all" else {agent}
    written: list[str] = []

    if not global_only and (targets & {"claude", "gemini", "antigravity", "codex"}):
        ws_skill = cwd / ".agents" / "skills" / "apitap" / "SKILL.md"
        ws_skill.parent.mkdir(parents=True, exist_ok=True)
        ws_skill.write_text(skill_md, encoding="utf-8")
        written.append(str(ws_skill))

    if not global_only and "claude" in targets:
        cl_skill = cwd / ".claude" / "skills" / "apitap" / "SKILL.md"
        cl_skill.parent.mkdir(parents=True, exist_ok=True)
        cl_skill.write_text(skill_md, encoding="utf-8")
        written.append(str(cl_skill))

        mcp_path = cwd / ".mcp.json"
        _merge_mcp_json(mcp_path, script_path, allow_transfer)
        written.append(str(mcp_path))

    if not global_only and "gemini" in targets:
        gem_skill = cwd / ".gemini" / "skills" / "apitap" / "SKILL.md"
        gem_skill.parent.mkdir(parents=True, exist_ok=True)
        gem_skill.write_text(skill_md, encoding="utf-8")
        written.append(str(gem_skill))

        gem_settings = cwd / ".gemini" / "settings.json"
        _merge_mcp_json(gem_settings, script_path, allow_transfer)
        written.append(str(gem_settings))

    if not global_only and "antigravity" in targets:
        agy_plugin_dir = cwd / ".agents" / "plugins" / "apitap"
        (agy_plugin_dir / "skills" / "apitap").mkdir(parents=True, exist_ok=True)
        (agy_plugin_dir / "plugin.json").write_text(
            json.dumps(
                {
                    "name": "apitap",
                    "author": {"name": "apitap", "url": "https://apitap.dev"},
                    "homepage": "https://apitap.dev/docs/llm-tooling",
                    "repository": "https://github.com/apitap/apitap-lib",
                },
                indent=2,
            )
            + "\n",
            encoding="utf-8",
        )
        _merge_mcp_json(agy_plugin_dir / "mcp_config.json", script_path, allow_transfer)
        (agy_plugin_dir / "skills" / "apitap" / "SKILL.md").write_text(skill_md, encoding="utf-8")
        written.append(str(agy_plugin_dir / "plugin.json"))
        written.append(str(agy_plugin_dir / "mcp_config.json"))

    if not global_only and "cursor" in targets:
        cur_mcp = cwd / ".cursor" / "mcp.json"
        _merge_mcp_json(cur_mcp, script_path, allow_transfer)
        written.append(str(cur_mcp))

        cur_rule = cwd / ".cursor" / "rules" / "apitap.mdc"
        cur_rule.parent.mkdir(parents=True, exist_ok=True)
        mdc = (
            "---\n"
            "description: Zero-hallucination apitap 0.69.11 data transfer, CDC, and cross-DB SQL rules\n"
            "globs: **/*.py\n"
            "alwaysApply: false\n"
            "---\n\n"
            + re.sub(r"^---[\s\S]*?---\s*", "", skill_md, count=1)
        )
        cur_rule.write_text(mdc, encoding="utf-8")
        written.append(str(cur_rule))

    if install_global:
        g_skill_dir = Path.home() / ".agents" / "skills" / "apitap"
        g_skill_dir.mkdir(parents=True, exist_ok=True)
        (g_skill_dir / "SKILL.md").write_text(skill_md, encoding="utf-8")
        written.append(str(g_skill_dir / "SKILL.md"))

        if "claude" in targets:
            cl_global_skills = Path.home() / ".claude" / "skills"
            cl_global_skills.mkdir(parents=True, exist_ok=True)
            cl_link = cl_global_skills / "apitap"
            if not cl_link.exists() and not cl_link.is_symlink():
                cl_link.symlink_to(g_skill_dir)
                written.append(f"{cl_link} -> {g_skill_dir}")

        if "gemini" in targets:
            gem_global_skills = Path.home() / ".gemini" / "skills"
            gem_global_skills.mkdir(parents=True, exist_ok=True)
            gem_link = gem_global_skills / "apitap"
            if not gem_link.exists() and not gem_link.is_symlink():
                gem_link.symlink_to(g_skill_dir)
                written.append(f"{gem_link} -> {g_skill_dir}")
            _merge_mcp_json(Path.home() / ".gemini" / "settings.json", script_path, allow_transfer)
            written.append(str(Path.home() / ".gemini" / "settings.json"))

        if "antigravity" in targets:
            _merge_mcp_json(Path.home() / ".gemini" / "config" / "mcp_config.json", script_path, allow_transfer)
            written.append(str(Path.home() / ".gemini" / "config" / "mcp_config.json"))

    print(f"apitap AI Harness initialized for agent={agent!r}:")
    for w in written:
        print(f"  + {w}")
    print("\nTip: Store DB URLs in your MCP `env` block and tell your agent to use `env:YOUR_DB_URL` so passwords never enter chat.")
    return 0


ALLOW_TRANSFER = os.environ.get("APITAP_MCP_ALLOW_TRANSFER", "0").strip().lower() in ("1", "true", "yes")


def main() -> int:
    global ALLOW_TRANSFER
    parser = argparse.ArgumentParser(prog="apitap_mcp.py", description="Official apitap MCP server & AI Harness initializer")
    parser.add_argument("--allow-transfer", action="store_true", help="Allow apitap_run_transfer to execute real transfers")
    sub = parser.add_subparsers(dest="cmd")

    p_init = sub.add_parser("init", help="Configure Claude Code, Gemini CLI, AGY (Antigravity), Cursor, or Codex skills & MCP")
    p_init.add_argument("--agent", choices=["claude", "gemini", "agy", "antigravity", "cursor", "codex", "all"], default="claude")
    p_init.add_argument("--global", dest="install_global", action="store_true", help="Also install global ~/.agents/skills/apitap & ~/.claude / ~/.gemini configs")
    p_init.add_argument("--global-only", dest="global_only", action="store_true", help="Configure global home directories only without writing to current directory")
    p_init.add_argument("--allow-transfer", action="store_true", help="Enable live transfer execution in generated MCP config")

    ns = parser.parse_args()
    if getattr(ns, "allow_transfer", False):
        ALLOW_TRANSFER = True

    if ns.cmd == "init":
        return cmd_init(ns.agent, ns.install_global or ns.global_only, ALLOW_TRANSFER, global_only=ns.global_only)

    serve_stdio()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
