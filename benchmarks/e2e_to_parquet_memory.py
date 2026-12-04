#!/usr/bin/env python3
"""Reader.to_parquet() stays inside the 256 MB / 0.5-cpu cage, and its file is the table.

Round I: the read lane's pipe count was priced for an Arrow drain (a consumer
that holds one batch). to_parquet's consumer, pyarrow's ParquetWriter and the
row group it accumulates, holds ~85 MB on its own, so 0.68.0 and cand7 planned
8 pipes at 256 MB and peaked at 212-238 MB, over the 205 MB memory gate (80% of
the cage). The read now takes the consumer's reserve (`_to_parquet_reserve` in
the Python package, measured constants beside it) into the pipe count.

Proof:
  1. RUNS times `apitap.read(SRC, table=T).to_parquet("/dev/null")` of the
     10M x 15-col seed inside `docker run --memory=256m --memory-swap=256m
     --cpus=0.5`: DOCKER must say no OOM and exit 0 on every run, the KERNEL's
     cgroup memory.peak must stay <= 205 MB on every run. Every peak is printed:
     a pyarrow upgrade that moves the writer's base shows up here first, and
     the constants in `_to_parquet_reserve` are re-measured then.
     (/dev/null so the peak is the process's, not the page cache of a file.)
  2. One run writes a real file into a host directory; DuckDB reads it back and
     its count and per-column sums equal the Postgres table's. That run is NOT
     in the 256 MB cage: the output file's page cache is charged to the
     container's cgroup, and writing 300-500 MB at 0.5 cpu outruns writeback,
     so a real-file run OOMs at 256 MB on 0.68.0 too (measured 2026-12-04:
     base068 231 MB peak, then killed). It runs at 1 GB, still capped, and
     asserts exactness only; the memory gate is the /dev/null runs above,
     which is apitap's own residency.
Every run also asserts the read planned more than one pipe, so a reserve that
was dropped (or a silent fall back to one stream) fails here and not only in a
review. The 256 MB runs prove the peak and the row count; the content check
runs at 1 GB, so do not read the cage runs as exactness proof. Needs cgroup v2
(`/sys/fs/cgroup/memory.peak`); on v1 the leg stops as a rig failure instead of
blaming the engine.

RED on cand7 (.so 86b40df1): 6 of 10 runs peaked 202-235 MB at the planner's
default (8 pipes); the assertion in 1. fails. GREEN on cand8: 161-190 MB.

Requires: >=4 host cores (the cage runs beside the rig), pyarrow and duckdb in
the interpreter running the leg (its site-packages is mounted into the cage).
Usage: e2e_to_parquet_memory.py [runs]   (default 10)
"""
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import _rig

SRC = "postgres://postgres:bench@127.0.0.1:5544/apitap_bench_src"
TABLE = "bench_data_10m_cap"
CAP_MB, CPUS, GATE_MB = 256, "0.5", 205
# The exactness write runs at 1 GB: a real output file's page cache is charged
# to its cgroup, and at 256 MB/0.5 cpu it OOMs on 0.68.0 as well (2026-12-04).
FILE_CAP_MB = 1024
NAME = "apitap-bench-e2e-topq"


def sh(args, **kw):
    return subprocess.run(args, capture_output=True, text=True, **kw)


def site_packages():
    import apitap
    return os.path.dirname(os.path.dirname(os.path.abspath(apitap.__file__)))


def cage(image, path, mounts=(), cap_mb=CAP_MB):
    code = ("import apitap\n"
            f"r = apitap.read({SRC!r}, table={TABLE!r})\n"
            f"n = r.to_parquet({path!r})\n"
            "print('ROWS', n)\n"
            "print('PARALLEL', r.parallel)")
    script = (f"python -c {shlex.quote(code)}; "
              "echo MEMPEAK=$(cat /sys/fs/cgroup/memory.peak)")
    sh(["docker", "rm", "-f", NAME])
    args = ["docker", "run", "--name", NAME, "--network", "host",
            f"--memory={cap_mb}m", f"--memory-swap={cap_mb}m", f"--cpus={CPUS}",
            "-v", f"{site_packages()}:/py:ro", "-e", "PYTHONPATH=/py"]
    for m in mounts:
        args += ["-v", m]
    r = sh(args + [image, "sh", "-c", script])
    state = sh(["docker", "inspect", "-f", "{{.State.OOMKilled}} {{.State.ExitCode}}",
                NAME]).stdout.strip()
    sh(["docker", "rm", NAME])
    out = (r.stdout or "") + (r.stderr or "")
    peak = re.search(r"MEMPEAK=(\d+)", out)
    rows = re.search(r"ROWS (\d+)", out)
    par = re.search(r"PARALLEL (\d+)", out)
    return state, (int(peak.group(1)) / 1048576 if peak else None), \
        (int(rows.group(1)) if rows else None), (int(par.group(1)) if par else None), out


def main():
    runs = int(sys.argv[1]) if len(sys.argv) > 1 else 10
    if (os.cpu_count() or 1) < 4:
        _rig.rig_fail(f"needs >=4 host cores ({os.cpu_count()})")
    image = f"python:{sys.version_info.major}.{sys.version_info.minor}-slim"
    if sh(["docker", "image", "inspect", image]).returncode != 0:
        if sh(["docker", "pull", image]).returncode != 0:
            _rig.rig_fail(f"cannot get {image}")
    want_rows = int(_rig.psql(f"SELECT count(*) FROM {TABLE}", _rig.PG_SRC))
    if want_rows < 1_000_000:
        _rig.rig_fail(f"seed {TABLE} has {want_rows} rows")
    # The shim's measured constant (2026-12-03, pyarrow 26.0.1). With it the
    # engine plans 5 pipes at 256 MB; a drift here must not pass silently,
    # because the unit test only sees the engine side.
    import apitap as _ap
    # 1.4 x 85 MiB truncated (118.999 MiB): the exact bytes the shim returns.
    want_reserve = 124_780_543
    got_reserve = _ap._to_parquet_reserve(0)
    if got_reserve != want_reserve:
        _rig.rig_fail(f"_to_parquet_reserve(0) is {got_reserve} B, "
                      f"expected {want_reserve} B")

    bad, peaks = [], []
    for i in range(1, runs + 1):
        state, peak, rows, par, out = cage(image, "/dev/null")
        peaks.append(peak)
        print(f"  run {i}: docker {state}, memory.peak {peak and round(peak)} MB, "
              f"rows {rows}, pipes {par}", flush=True)
        if peak is None and state == "false 0":
            _rig.rig_fail("no /sys/fs/cgroup/memory.peak in the cage — this leg needs cgroup v2")
        if state != "false 0" or peak is None or rows != want_rows:
            print(out[-1500:])
            bad.append(f"run {i}: docker {state}, rows {rows} of {want_rows}")
        elif par is None or par < 2:
            bad.append(f"run {i}: the read planned {par} pipe(s) — the consumer reserve was not applied")
        elif peak > GATE_MB:
            bad.append(f"run {i}: memory.peak {peak:.0f} MB > {GATE_MB} MB")
    got = [p for p in peaks if p is not None]
    if got:
        print(f"  peaks: min {min(got):.0f}  max {max(got):.0f} MB  (gate {GATE_MB} MB, cage {CAP_MB} MB)")

    # The file is the table: one real write, read back by DuckDB.
    d = tempfile.mkdtemp(prefix="apitap-e2e-topq-")
    os.chmod(d, 0o777)
    try:
        state, peak, rows, par, out = cage(image, "/out/t.parquet",
                                           mounts=(f"{d}:/out",), cap_mb=FILE_CAP_MB)
        if state != "false 0" or rows != want_rows:
            print(out[-1500:])
            bad.append(f"file run: docker {state}, rows {rows}")
        else:
            import duckdb
            cols = [c for c, t in (x.split("|") for x in _rig.psql(
                f"SELECT column_name||'|'||data_type FROM information_schema.columns "
                f"WHERE table_name='{TABLE}' ORDER BY ordinal_position", _rig.PG_SRC).splitlines())
                if t in ("bigint", "integer", "smallint")]
            q = "count(*)" + "".join(f", sum({c})" for c in cols)
            g = duckdb.connect().execute(f"SELECT {q} FROM read_parquet('{d}/t.parquet')").fetchone()
            w = _rig.psql(f"SELECT {' || chr(124) || '.join(['count(*)::text'] + [f'coalesce(sum({c}),0)::text' for c in cols])} "
                          f"FROM {TABLE}", _rig.PG_SRC).strip()
            gs = "|".join(str(x if x is not None else 0) for x in g)
            print(f"  file: {rows} rows, DuckDB {gs} vs Postgres {w}")
            if gs != w:
                bad.append(f"file differs from the table: DuckDB {gs} vs Postgres {w}")
    finally:
        shutil.rmtree(d, ignore_errors=True)

    if bad:
        print("\nTO_PARQUET MEMORY: FAILED")
        for b in bad:
            print(f"  !! {b}")
        return 1
    print("\n✓ to_parquet stays inside the 256 MB / 0.5-cpu cage (peak <= 205 MB on every run) "
          "and its file equals the table")
    return 0


if __name__ == "__main__":
    sys.exit(main())
