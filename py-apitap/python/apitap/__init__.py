"""apitap — move whole tables between databases at wire speed, in bounded memory.

The engine is Rust (see https://apitap.dev); this package is a thin binding.

    import apitap

    report = apitap.transfer(
        "postgres://user:pass@src-host/db",
        "postgres://user:pass@dst-host/db",
        table="public.events",
    )
    print(report.rows, report.elapsed_ms)

    # Many tables — or a whole schema — through ONE resource budget:
    report = apitap.transfer(src, dst, tables=["public.events", "public.users"])
    report = apitap.transfer(src, dst, schema="public")
"""

from __future__ import annotations

from dataclasses import dataclass

from apitap._apitap import (
    LockedError,
    __version__,
    mem_limit_bytes as _mem_limit_bytes,
    read as _read,
    sql as _sql,
    sql_into as _sql_into,
    sql_live as _sql_live,
    request_stop,
    read_schema as _read_schema,
    transfer as _transfer,
    transfer_many as _transfer_many,
)

__all__ = [
    "read",
    "sql",
    "Reader",
    "transfer",
    "request_stop",
    "TransferReport",
    "TableResult",
    "MultiTransferError",
    "LockedError",
    "__version__",
]


@dataclass(frozen=True)
class TableResult:
    """One table's outcome inside a multi-table transfer."""

    table: str
    """Source table (the destination table has the same name)."""
    rows: int
    """Rows landed (0 on error — a failed table commits nothing)."""
    elapsed_ms: int
    """Wall-clock for this table, from the moment it got its pipes."""
    parallel: int
    """Pipes this table ran with (its slice of the shared budget)."""
    error: str | None
    """``None`` = success. A failed table never poisons its siblings: each keeps
    the single-table atomicity, so its destination holds either the previous
    table or the complete new one — never a partial."""


@dataclass(frozen=True)
class TransferReport:
    """What a transfer did."""

    rows: int
    """Rows landed in the destination (multi-table: sum over successful tables)."""
    elapsed_ms: int
    """Wall-clock duration of the whole transfer."""
    parallel: int
    """Single table: concurrent pipes actually used (0 = empty source).
    Multi-table: the shared pipe budget the tables drew from."""
    tables: tuple[TableResult, ...] | None = None
    """Per-table outcomes for a multi-table run; ``None`` for a single table."""


# LockedError comes from the extension module (see py-apitap/src/lib.rs) rather
# than being defined here, because the engine already distinguishes this case and
# re-deriving it from the message would be the string matching it exists to
# avoid. It subclasses RuntimeError, so code that predates it still catches it:
#
#     try:
#         apitap.transfer(src, dst, table="orders")
#     except apitap.LockedError:
#         return  # another run has it; the scheduler will come back
#
# Raised before a row moves. The destination is untouched when it is raised.


class MultiTransferError(RuntimeError):
    """Some tables of a multi-table run failed. The tables that succeeded ARE
    committed (each table lands atomically and independently); ``report`` holds
    the full per-table detail, ``report.tables`` includes every error."""

    def __init__(self, message: str, report: TransferReport):
        super().__init__(message)
        self.report = report

    def __reduce__(self):
        # Exceptions pickle-reconstruct via cls(*args); args holds only the
        # message, so spell out both — a worker-process failure must arrive
        # intact, report included, not die re-raising with a TypeError.
        return (MultiTransferError, (self.args[0], self.report))


class Reader:
    """A running parallel read. Consume it ONCE, whichever way you like:

    - ``reader.to_polars()`` — the one-liner (needs ``pip install polars``)
    - ``reader.lazy()`` — a polars LazyFrame: write ordinary polars
      (filter/group_by/agg) and ``.collect(engine="streaming")`` pulls the
      table through in constant memory — 10M rows fit a 256 MB container
    - ``for df in reader.batches():`` — small polars DataFrames, one per
      Arrow batch, constant memory
    - ``reader.to_parquet(path)`` — table → Parquet file, constant memory
    - ``pl.DataFrame(reader)`` / ``pa.table(reader)`` / DuckDB — via the
      Arrow PyCapsule protocol, zero-copy
    - ``reader.to_arrow()`` / ``reader.to_pandas()``

    Batches stream on demand: memory holds the batches in flight, never the
    table. With ``parallel > 1`` row order across batches is
    nondeterministic — pass ``parallel=1`` for source order, or sort the
    frame (cheaper than giving up parallel read bandwidth).
    """

    def __init__(self, src, table, cursor, parallel, query, columns=None, where=None):
        self._args = (src, table, cursor, parallel, query, columns)
        self._where = where
        self._native = None
        # Bytes this consumer holds beside the read (to_parquet sets it);
        # the engine's pipe count leaves them room.
        self._consumer_reserve = 0

    def _start(self, materialize: bool):
        # The engine starts on FIRST consumption and picks its strategy
        # from how you consume: to_polars()/to_arrow() build one giant
        # batch per pipe in Rust (fewest FFI crossings, no rechunk);
        # streaming consumers get cgroup-sized batches, memory bounded.
        if self._native is None:
            src, table, cursor, parallel, query, columns = self._args
            self._native = _read(src, table, cursor=cursor, parallel=parallel,
                                 query=query, materialize=materialize,
                                 columns=columns, where_sql=self._where,
                                 consumer_reserve=self._consumer_reserve)
        return self._native

    def __arrow_c_stream__(self, requested_schema=None):
        return self._start(False).__arrow_c_stream__(requested_schema)

    def __arrow_c_schema__(self):
        # DuckDB binds by the schema, then opens the stream once; without
        # this it opened the one-shot stream twice and the scan was refused.
        return self._start(False).__arrow_c_schema__()

    @property
    def columns(self):
        # Schema only: the engine starts on the first consumer, so asking for
        # the columns must not lock in a pipe plan before to_parquet() can
        # declare what its writer holds (the consumer reserve).
        if self._native is not None:
            return self._native.columns()
        src, table, _cursor, _parallel, query, columns = self._args
        if query is None and columns is None:
            return [name for name, _tag, _nullable in _read_schema(src, table)]
        return self._start(False).columns()

    @property
    def parallel(self):
        """The pipes the read plan actually opened (after the memory clamp
        and the shared claim), not the number asked for."""
        return self._start(False).parallel

    def to_polars(self):
        """The primary path: ``apitap.read(...).to_polars()``."""
        try:
            import polars as pl
        except ImportError as e:
            raise ImportError(
                "to_polars() needs polars — pip install polars "
                "(or use to_arrow() / to_pandas())"
            ) from e
        self._start(True)
        return pl.DataFrame(self)

    def to_arrow(self):
        try:
            import pyarrow as pa
        except ImportError as e:
            raise ImportError("to_arrow() needs pyarrow — pip install pyarrow") from e
        self._start(True)
        return pa.table(self)

    def to_pandas(self):
        return self.to_arrow().to_pandas()

    def lazy(self):
        """A polars LazyFrame over the STREAM — write ordinary polars and let
        ``collect(engine="streaming")`` pull batches through constant memory::

            top = (apitap.read(src, table="events")
                   .lazy()
                   .filter(pl.col("amount") > 100)
                   .group_by("status").agg(pl.len())
                   .collect(engine="streaming"))

        Ten million rows aggregate in a 256 MB container this way — the full
        DataFrame never exists. The query's COLUMN PROJECTION is pushed all
        the way into the SQL: a query touching 2 of 15 columns makes the
        server serialize and this side decode only those 2. The FILTER
        pushes too when a conservative SQL translation exists (arithmetic,
        comparisons, AND/OR — see ``_predicate_sql``): the server then
        skips serializing the dropped rows entirely. Predicates always
        re-run client-side, and head() prunes per batch. One-shot: collect
        once.
        """
        try:
            import polars as pl
            from polars.io.plugins import register_io_source
        except ImportError as e:
            raise ImportError(
                "lazy() needs polars >= 1.0 and pyarrow — "
                "pip install polars pyarrow"
            ) from e
        if self._native is not None:
            raise RuntimeError(
                "lazy() must be this Reader's first consumption — make a "
                "fresh apitap.read(...) for it"
            )
        src, table, cursor, parallel, query, _ = self._args
        where_user = self._where

        def dtype(tag):
            if tag.startswith("decimal:"):
                _, p, s = tag.split(":")
                return pl.Decimal(int(p), int(s))
            return {
                "i16": pl.Int16, "i32": pl.Int32, "i64": pl.Int64,
                "f32": pl.Float32, "f64": pl.Float64, "bool": pl.Boolean,
                "date": pl.Date, "ts:utc": pl.Datetime("us", "UTC"),
                "ts:naive": pl.Datetime("us"), "str": pl.String,
                "text": pl.String, "bin": pl.Binary,
            }[tag]

        # Cheap schema-only probe — the engine starts LATER, inside the
        # collect, once polars has told us which columns the query needs.
        probed = _read_schema(src, table)
        schema = pl.Schema({name: dtype(tag) for name, tag, _ in probed})
        # Strings the reader made out of non-text columns (json, arrays,
        # time, …): the server would judge a pushed predicate on the native
        # value, not on the string polars sees (MASTER M-46).
        text_cols = {name for name, tag, _ in probed if tag == "text"}

        str_cols = {
            n for n, dt in schema.items() if dt in (pl.String, pl.Binary)
        }
        float_cols = {
            n for n, dt in schema.items() if dt in (pl.Float32, pl.Float64)
        }
        # Float32/16 do not cross the wire safely: polars compares them
        # widened against a Float64 literal while the server compares at the
        # column's own precision, so the pushed predicate drops rows polars
        # keeps (review R2-8). And LOGIC needs to know which operands are
        # boolean — `&` on integers must never render as SQL AND.
        float32_cols = {
            n for n, dt in schema.items() if dt in (pl.Float32, pl.Float16)
        }
        bool_cols = {n for n, dt in schema.items() if dt == pl.Boolean}
        # Arithmetic on these wraps in polars at the column's width and
        # widens on the server: `i16_col + 1 < 0` keeps 32767 in polars, the
        # server drops it (MASTER M-46). Int64 overflow is an error on both
        # servers, which the fallback below absorbs.
        narrow_cols = {
            n for n, dt in schema.items()
            if dt in (pl.Int8, pl.Int16, pl.Int32, pl.UInt8, pl.UInt16, pl.UInt32, pl.UInt64)
        }
        is_my = src.split("://", 1)[0].lower().startswith("mysql")

        def source(with_columns, predicate, n_rows, batch_size):
            import itertools

            import pyarrow as pa
            cols = list(with_columns) if with_columns is not None else None
            # FILTER pushdown: a conservative subset of the predicate is
            # rendered as SQL and ANDed into every span statement — the
            # server filters, so the wire and the decoders only carry
            # survivors. The polars filter below still runs on whatever
            # arrives: the pushdown is bandwidth, never correctness.
            where = (
                _predicate_sql(
                    predicate, set(schema.names()), str_cols, float_cols,
                    float32_cols, bool_cols, is_my, text_cols, narrow_cols
                )
                if predicate is not None
                else None
            )

            def batches(push):
                # where= decides the result, so it rides every attempt;
                # only the lazy translation (push) is optional.
                native = _read(src, table, cursor=cursor, parallel=parallel,
                               query=query, materialize=False, columns=cols,
                               push_where=push, where_sql=where_user)
                return iter(pa.RecordBatchReader.from_stream(native))

            # A pushed predicate the server rejects (a type it will not
            # compare, an overflow) used to fail the read; the pushdown is
            # an optimization, so the read starts over without it. Only
            # before the first batch — after one is out, a retry would
            # repeat rows (MASTER M-46).
            try:
                it = batches(where)
                first = next(it, None)
            except Exception:
                if where is None:
                    raise
                it = batches(None)
                first = next(it, None)
            taken = 0
            # The engine emits exactly the requested columns in the
            # requested order — no per-batch select needed.
            for batch in itertools.chain([first] if first is not None else [], it):
                df = pl.from_arrow(batch)
                if predicate is not None:
                    df = df.filter(predicate)
                if n_rows is not None:
                    remaining = n_rows - taken
                    if remaining <= 0:
                        return
                    if df.height > remaining:
                        df = df.head(remaining)
                taken += df.height
                yield df

        return register_io_source(source, schema=schema)

    def batches(self):
        """Iterate the table as SMALL polars DataFrames — one per Arrow
        batch, constant memory, no pyarrow ceremony::

            for df in apitap.read(src, table="events").batches():
                ...   # df is a plain polars DataFrame, a few MB each
        """
        try:
            import polars as pl
            import pyarrow as pa
        except ImportError as e:
            raise ImportError(
                "batches() needs polars and pyarrow — pip install polars pyarrow"
            ) from e
        for batch in pa.RecordBatchReader.from_stream(self):
            yield pl.from_arrow(batch)

    def to_parquet(self, path, *, compression="zstd", row_group_bytes=None,
                   **writer_kwargs):
        """Stream the table into a Parquet file at constant memory; returns
        the row count. ``apitap.read(src, table="t").to_parquet("t.parquet")``
        moves a 10M-row table through a 256 MB container.

        Batches accumulate to ~``row_group_bytes`` of Arrow data before each
        row group is written. Measured on the 15-col 10M bench: 128 MB groups
        beat per-batch flushing on every axis at once (25.7 s → 21.3 s,
        497 MB → 366 MB, lower peak RSS) — but 16 MB groups LOSE density to
        per-batch flushing (dictionary pages blow their 1 MB limit mid-group
        and the remainder goes plain), so the default only buys big groups
        where the cgroup limit affords real ones; capped containers keep the
        per-batch path (``row_group_bytes=0``), whose memory profile is the
        proven one. Pass an explicit value to override either way."""
        try:
            import pyarrow as pa
            import pyarrow.parquet as pq
        except ImportError as e:
            raise ImportError("to_parquet() needs pyarrow — pip install pyarrow") from e
        if row_group_bytes is None:
            # The engine's own limit, not the root memory.max: on cgroup v1,
            # --cgroupns=host, a systemd MemoryMax slice or APITAP_MEM_BUDGET
            # that file is absent or "max", and a 256 MB box took 128 MB
            # groups on top of the engine's full budget (N29).
            limit = _mem_limit_bytes()
            if limit is None:
                row_group_bytes = 128 << 20
            else:
                cand = min(128 << 20, limit // 8)
                row_group_bytes = cand if cand >= 64 << 20 else 0
        self._consumer_reserve = _to_parquet_reserve(row_group_bytes)
        reader = pa.RecordBatchReader.from_stream(self)
        rows = 0
        buf, buf_bytes = [], 0
        with pq.ParquetWriter(path, reader.schema, compression=compression,
                              **writer_kwargs) as w:
            def flush():
                nonlocal buf, buf_bytes
                w.write_table(pa.Table.from_batches(buf, schema=reader.schema))
                buf, buf_bytes = [], 0
            for batch in reader:
                buf.append(batch)
                buf_bytes += batch.nbytes
                rows += batch.num_rows
                if buf_bytes >= row_group_bytes:
                    flush()
            if buf:
                flush()
        return rows


# What Reader.to_parquet() holds beside the read, whatever the pipe count:
# pyarrow, its ParquetWriter, and the row group it accumulates. Measured
# 2026-12-03 (round I) with pyarrow 26.0.1 on the 10M x 15-col ice_src read,
# cage 0.5 cpu / 256 MB, peak from cgroup memory.peak: to_parquet at
# parallel=1 peaked 113-120 MB against a plain Arrow drain's 31 MB, so the
# writer's base is ~85 MB with per-batch row groups (row_group_bytes=0); with
# 64 MiB groups (1 cpu / 512 MB) parallel=1 peaked 190 MB, i.e. ~1.2 x the
# group on top. The per-pipe slope was the same ~16.5 MB for both consumers.
# HEADROOM keeps the cage's planned peak near 185 MB (5 pipes) against the
# 205 MB gate, which the 10-run spread (+-10-15 MB) needs. A pyarrow upgrade
# that moves the base shows up in the gate leg e2e_to_parquet_memory.py
# (prints the peak, fails above 205 MB at the cage): re-measure these then.
_TO_PARQUET_BASE = 85 << 20
_TO_PARQUET_RG_FACTOR = 1.2
_TO_PARQUET_HEADROOM = 1.4


def _to_parquet_reserve(row_group_bytes):
    return int(_TO_PARQUET_HEADROOM * (_TO_PARQUET_BASE + _TO_PARQUET_RG_FACTOR * row_group_bytes))


def _predicate_sql(predicate, allowed, str_cols, float_cols, float32_cols, bool_cols, is_my,
                   text_cols=frozenset(), narrow_cols=frozenset()):
    """Render a polars predicate as a SQL WHERE fragment, or None.

    Only a conservative subset crosses the wire: arithmetic (+ - * %) and
    comparisons over non-string columns, equality on strings, AND/OR,
    boolean and numeric literals. Range comparisons on text differ between
    server collations and polars byte order; `<>` on text differs too, and
    asymmetrically: a collation can make `<>` match FEWER rows (MySQL
    `*_ci`: 'Active' <> 'ACTIVE ' is false there, true in polars; Postgres
    `char(n)` ignores trailing spaces), and the dropped rows are exactly
    what the client-side filter cannot recover. `=` can only match MORE
    rows, which the client-side filter then removes — bandwidth, never
    correctness — so it stays. (system review 2026-10-07, §0 #9). Casts are
    elided only around literals (polars' automatic widening) — a cast over
    a COLUMN changes values and must not be dropped. `!=` between two
    float subtrees is refused (Postgres defines NaN = NaN as true; IEEE
    says false). Backslashes in string literals are refused (their meaning
    depends on server escape modes this session never pinned). Column
    names must exist in the schema; anything else — including any
    surprise in the serialized expression tree, which is not a stable
    format across polars versions — returns None and the filter simply
    stays client-side. The client-side filter runs regardless, so this
    function is a bandwidth optimization and never a correctness
    dependency.
    """
    import json

    try:
        raw = predicate.meta.serialize(format="json")
        ir = json.loads(raw)
    except Exception:
        return None

    CMP = {"Eq": "=", "NotEq": "<>", "Lt": "<", "LtEq": "<=",
           "Gt": ">", "GtEq": ">="}
    # Strings: ONLY equality crosses the wire. A server collation can drop
    # rows for `<>` that polars keeps and the client-side filter can never
    # bring back; `=` can only add rows the filter removes. See the docstring.
    STR_OK = {"Eq"}
    # Modulus is NOT here on purpose: polars modulo is floored (-3 % 2 = 1),
    # the servers truncate (-3 % 2 = -1) — the pushed predicate would drop
    # rows polars keeps (review R2-8).
    ARITH = {"Plus": "+", "Minus": "-", "Multiply": "*"}
    LOGIC = {"And": "AND", "Or": "OR", "LogicalAnd": "AND", "LogicalOr": "OR"}
    INT_T = {"Int", "Int8", "Int16", "Int32", "Int64",
             "UInt8", "UInt16", "UInt32", "UInt64"}
    FLOAT_T = {"Float", "Float32", "Float64"}

    def quote(name):
        if is_my:
            return "`" + name.replace("`", "``") + "`"
        return '"' + name.replace('"', '""') + '"'

    def lit(v):
        # -> (sql, stringy, floaty, booly)
        if isinstance(v, dict) and len(v) == 1:
            (t, x), = v.items()
            if t in ("Dyn", "Scalar"):
                return lit(x)
            if t in INT_T:
                if isinstance(x, bool) or not isinstance(x, int):
                    raise ValueError("non-int payload")
                return str(x), False, False, False
            if t in ("Float32", "Float16"):
                # polars compares at f32; the server widens the literal to
                # double and compares there (MASTER M-46).
                raise ValueError("float32 literal")
            if t in FLOAT_T:
                if not isinstance(x, (int, float)) or isinstance(x, bool):
                    raise ValueError("non-float payload")
                f = float(x)
                if f != f or f in (float("inf"), float("-inf")):
                    raise ValueError("non-finite literal")
                return repr(f), False, True, False
            if t == "Boolean":
                if not isinstance(x, bool):
                    raise ValueError("non-bool payload")
                return ("TRUE" if x else "FALSE"), False, False, True
            if t in ("String", "StrOwned", "Str"):
                if not isinstance(x, str):
                    raise ValueError("non-str payload")
                if "\x00" in x or "\\" in x:
                    raise ValueError("unsafe byte in literal")
                return "'" + x.replace("'", "''") + "'", True, False, False
            if t == "Date":
                # Days since the epoch — both dialects take DATE 'Y-M-D', and
                # a DATE column compares to it with identical ordering on
                # either side of the wire (no collation, no timezone).
                if isinstance(x, bool) or not isinstance(x, int):
                    raise ValueError("non-int date payload")
                import datetime

                d = datetime.date(1970, 1, 1) + datetime.timedelta(days=x)
                return "DATE '" + d.isoformat() + "'", False, False, False
        raise ValueError(f"literal {v!r}")

    def walk(n):
        # -> (sql, stringy, floaty, booly, narrow)
        if not isinstance(n, dict) or len(n) != 1:
            raise ValueError(f"node {n!r}")
        (k, v), = n.items()
        if k == "Column":
            name = v if isinstance(v, str) else v.get("name")
            if name not in allowed:
                raise ValueError(f"unknown column {name!r}")
            if name in float32_cols:
                # Float32 columns compare at different precisions on the two
                # sides (review R2-8): never push.
                raise ValueError("float32 column")
            if name in text_cols:
                # json/arrays/time/… read as text: the server compares the
                # native value, polars the string (MASTER M-46).
                raise ValueError("column read as text")
            return (quote(name), name in str_cols, name in float_cols,
                    name in bool_cols, name in narrow_cols)
        if k == "Literal":
            return lit(v) + (False,)
        if k == "Cast":
            # Elide ONLY the widening casts polars wraps around literals.
            # A cast over a column changes the values being compared —
            # dropping it would make the server filter on different data
            # than polars sees (rows lost silently, the client filter
            # cannot resurrect what never arrived).
            inner = v.get("expr")
            if not (isinstance(inner, dict) and set(inner) == {"Literal"}):
                raise ValueError("cast over non-literal")
            dt = json.dumps(v.get("dtype", ""))
            sql, stringy, floaty, booly = lit(inner["Literal"])
            if booly:
                # A cast of a Boolean literal to a number is 1/0 in polars
                # and TRUE/FALSE on the server (MASTER M-46).
                raise ValueError("cast over a boolean literal")
            if floaty and "Float" not in dt and not float(sql).is_integer():
                # polars casts 3.7 to an int as 3; eliding the cast
                # compared against 3.7 and dropped the rows equal to 3
                # (MASTER M-46).
                raise ValueError("non-integral literal cast to an int")
            if "Float32" in dt or "Float16" in dt:
                # A Float32 literal cast must NOT be elided: polars compares
                # the literal widened, the server at the column's precision,
                # and the pushed predicate drops rows polars keeps (review
                # R2-8).
                raise ValueError("float32 literal cast")
            if not any(t in dt for t in ("Int", "Float", "UInt")):
                raise ValueError("non-numeric cast")
            return walk(inner)
        if k == "BinaryExpr":
            op = v["op"]
            if not isinstance(op, str):
                raise ValueError(f"op shape {op!r}")
            left, ls, lf, lb, ln = walk(v["left"])
            right, rs, rf, rb, rn = walk(v["right"])
            floaty = lf or rf
            if op in LOGIC:
                # `&`/`|` on integers arrive as the same ops (review R2-8):
                # rendering them as SQL AND/OR drops rows on MySQL and is a
                # type error on Postgres. Boolean operands only.
                if not (lb and rb):
                    raise ValueError("logical op on non-boolean operands")
                return f"({left} {LOGIC[op]} {right})", False, False, True, False
            if op in CMP:
                if (ls or rs) and op not in STR_OK:
                    raise ValueError("string range comparison")
                if op == "NotEq" and lf and rf:
                    raise ValueError("float != float (NaN semantics differ)")
                return f"({left} {CMP[op]} {right})", False, False, True, False
            if op in ARITH:
                if ls or rs:
                    raise ValueError("string arithmetic")
                if ln or rn:
                    raise ValueError("arithmetic on a narrow int column")
                return f"({left} {ARITH[op]} {right})", False, floaty, False, False
            raise ValueError(f"op {op!r}")
        raise ValueError(f"node kind {k!r}")

    try:
        sql, stringy, _, _, _ = walk(ir)
        return None if stringy else sql
    except Exception:
        return None


class SqlResult:
    """The answer of :func:`sql`: an Arrow stream. ``to_polars()``, or hand it to
    DuckDB, polars or pyarrow directly (``__arrow_c_stream__``)."""

    def __init__(self, native):
        self._native = native

    def __arrow_c_stream__(self, requested_schema=None):
        return self._native.__arrow_c_stream__(requested_schema)

    def __arrow_c_schema__(self):
        return self._native.__arrow_c_schema__()

    @property
    def columns(self):
        return self._native.columns()

    def to_polars(self):
        try:
            import polars as pl
        except ImportError as e:
            raise ImportError("to_polars() needs polars — pip install polars") from e
        return pl.DataFrame(self)


def sql(query: str, *, sources: dict[str, str], dest: str | None = None,
        table: str | None = None, mode: str | None = None):
    """Join and aggregate tables of different databases in one SQL statement.

    The engine is apitap's own, in Rust: each table's filters and columns are
    pushed into its own server, the join key's range is intersected and pushed
    into both, the GROUP BY table becomes a compact key map, and the other
    table streams past it into the aggregates — no joined row is ever built,
    so a 5 GB × 5 GB join runs in a 256 MB container::

        apitap.sql(
            "SELECT o_orderpriority, SUM(l_extendedprice * (1 - l_discount)) AS revenue "
            "FROM pg.lineitem l JOIN my.orders o ON l.l_orderkey = o.o_orderkey "
            "WHERE l.l_shipdate > DATE '1995-03-15' GROUP BY 1 ORDER BY 1",
            sources={"pg": "postgres://…", "my": "mysql://…"},
        ).to_polars()

    It runs one table, two tables joined on an integer key, or a star of three
    or more (every other table joined by its key, single or two-column, to a
    table already joined), with per-table ``WHERE`` conditions pushed to each
    server, an ``OR`` across tables, ``IN``/``EXISTS`` subqueries (``HAVING``
    over the subquery's key included), ``CASE`` over one table, ``EXTRACT(YEAR
    FROM col)``, derived tables, ``GROUP BY`` columns of any joined table and
    ``SUM``/``COUNT``/``MIN``/``MAX``/``AVG`` with exact decimals, ``HAVING``,
    ``COUNT(DISTINCT …)`` and a plain ``SELECT`` with no aggregate. ``WITH``
    (CTEs), scalar and correlated scalar subqueries (as a comparison operand)
    and a ``LEFT JOIN`` grouped by the preserved table's key run as stages:
    each inner answer held in memory up to a sixteenth of the memory limit,
    then on disk. ``SELECT *``, ``UNION``, window functions, ``OFFSET``/``FETCH``
    and anything else are refused before a row is read, naming what is not
    supported. Every read of one Postgres server runs in one snapshot for the
    whole statement (MySQL sources take none); text compares and ``GROUP BY``
    follow each column's collation (MySQL ``_ci``/``_ai_ci``, ``CHAR`` padding).

    The answer is streamed a chunk at a time: hand a large one to DuckDB or
    pyarrow, or land it with ``dest=``; ``.to_polars()`` and a Python list
    hold all of it.

    With ``dest=`` and ``table=`` the answer lands in that destination instead,
    through the same path :func:`transfer` takes (typed columns, staging,
    atomic swap), and a :class:`TransferReport` comes back::

        apitap.sql(QUERY, sources={...}, dest="clickhouse://…/analytics",
                   table="revenue_by_priority")

    With ``mode="log_based"`` as well, the answer is an incremental view: the
    first run reads the table once at a replication slot's snapshot, and every
    later run moves the answer by the changes since the last one, with no
    re-read. A view is kept over one Postgres table or a Postgres × MySQL join
    (Postgres tables need ``REPLICA IDENTITY FULL``) with
    ``SUM``/``COUNT``/``AVG``; ``MIN``/``MAX`` are refused. The
    view's state lives in ``APITAP_STATE_DIR`` (default ``~/.apitap/views``)::

        apitap.sql("SELECT status, COUNT(*), SUM(amount) FROM pg.orders GROUP BY 1",
                   sources={"pg": PG}, dest=CH, table="orders_by_status",
                   mode="log_based")
    """
    if (dest is None) != (table is None):
        raise ValueError("sql(): pass dest= and table= together")
    if mode not in (None, "replace", "log_based"):
        raise ValueError(f"sql(): mode={mode!r}: use 'log_based' for an incremental view, or leave it out")
    if mode == "log_based":
        if dest is None:
            raise ValueError("sql(mode='log_based') keeps a view in a destination: pass dest= and table=")
        rows, elapsed_ms, used = _sql_live(query, dict(sources), dest, table)
        return TransferReport(rows=rows, elapsed_ms=elapsed_ms, parallel=used)
    if dest is not None:
        rows, elapsed_ms, used = _sql_into(query, dict(sources), dest, table)
        return TransferReport(rows=rows, elapsed_ms=elapsed_ms, parallel=used)
    return SqlResult(_sql(query, dict(sources)))


def read(
    src: str,
    table: str | None = None,
    *,
    cursor: str | None = None,
    parallel: int | None = None,
    query: str | None = None,
    columns: list[str] | None = None,
    where: str | None = None,
) -> Reader:
    """Read a Postgres or MySQL table straight into a DataFrame, at wire speed.

    One line, no knobs required::

        df = apitap.read("postgres://user:pass@host/db", table="public.orders").to_polars()
        df = apitap.read("mysql://user:pass@host/db", table="orders").to_polars()

    The engine runs the same parallel binary range pipes the transfer
    routes use and decodes them into Arrow batches in Rust — Python only
    ever receives buffer pointers. Memory stays bounded (batches in
    flight, sized off the cgroup limit), so big tables read fine from
    small containers.

    Args:
        src: ``postgres://`` or ``mysql://`` source URL.
        table: Source table, optionally schema-qualified.
        cursor: Integer column for the delta split and for a full run on
            PG < 14 or a partitioned parent (default: the integer PK). A full
            PG 14+ Postgres run splits by TID ranges and ignores it; PK-less
            MySQL tables read as one stream.
        parallel: Concurrent range pipes; default auto. ``1`` = source order.
        query: Raw SQL instead of a table (coming next — refused loudly today).
        columns: Read only these columns, in this order (default: all).
            ``.lazy()`` fills this automatically from the query's projection.
        where: A row filter in the source's own SQL, run by the server
            (``"l_shipdate > DATE '1995-03-15'"``). It must be one SQL
            expression; anything else is refused before a row is read.
            ``.lazy()`` filters still push down on top of it.
    """
    if (table is None) == (query is None):
        raise ValueError("pass exactly one of table=…, query=…")
    if query is not None:
        raise ValueError(
            "read: query= lands next — pass table= (and optionally cursor=) today"
        )
    return Reader(src, table, cursor, parallel, query, columns, where)


def _split_ddl(value, name):
    """`partition_by`/`order_by` as either one clause for every table, or a dict
    keyed by table name for a group where each table wants its own.

    Returns (global_clause, per_table_map). A dict is NOT collapsed into a
    global value: a table missing from the dict falls back to the engine
    default, which is what "give me a custom column for these three tables"
    should mean.
    """
    if value is None:
        return None, None
    if isinstance(value, str):
        return value, None
    if isinstance(value, dict):
        if not value:
            return None, None
        bad = [k for k, v in value.items() if not isinstance(k, str) or not isinstance(v, str)]
        if bad:
            raise ValueError(
                f"{name}={value!r}: a dict must map table name -> clause, both strings"
            )
        return None, dict(value)
    raise ValueError(
        f"{name}={value!r}: pass a string for every table, or a dict "
        f"{{table: clause}} for per-table clauses"
    )


def transfer(
    src: str,
    dst: str,
    table: str | None = None,
    *,
    tables: list[str] | dict[str, str] | None = None,
    schema: str | None = None,
    dest_table: str | None = None,
    parallel: int | None = None,
    cursor: str | None = None,
    chunk_bytes: int | None = None,
    durable: bool = True,
    mode: str = "replace",
    engine: str | None = None,
    order_by: str | dict[str, str] | None = None,
    on_cluster: str | None = None,
    partition_by: str | dict[str, str] | None = None,
    changelog: bool = False,
    slots: int | str | None = None,
) -> TransferReport:
    """Copy one table, a list of tables, or a whole schema from ``src`` to ``dst``.

    Exactly one of ``table``, ``tables``, ``schema`` picks the scope. The URL
    schemes pick the route — ``postgres://``/``postgresql://``, ``mysql://``,
    ``gsheets://<spreadsheet_id>?credentials=/path/key.json`` (tabs are the
    tables, all-text, replace only), ``github://owner/repo[/dir]?ref=main``
    (CSV files are the tables, all-text, replace only),
    ``github+api://owner/repo`` (issues/PRs/commits/stars… as typed tables,
    incremental where the API allows) sources — Postgres (logical replication)
    and MySQL/MariaDB (binlog) sources additionally support ``mode="log_based"`` batch
    CDC (every change, drained per scheduled run, snapshot-pinned bootstrap) —
    ``postgres://``,
    ``clickhouse://`` (``clickhouse+https://`` for TLS),
    ``bigquery://<project>/<dataset>?credentials=/path/key.json``,
    ``gcs://<bucket>[/prefix]?format=csv|parquet&credentials=/path/key.json``
    (files: one composed .csv.gz per table, or a directory of Parquet parts),
    ``s3://<bucket>[/prefix]?format=parquet&endpoint=…`` (S3/MinIO/R2, Parquet
    files), ``iceberg://<catalog-host:port>/<namespace>?warehouse=…&endpoint=…``
    (Apache Iceberg via any REST catalog; replace/append/merge are real
    snapshot commits) destinations — and
    each pair negotiates its fastest wire format (raw binary COPY passthrough,
    in-flight RowBinary transcode, raw wire decode, or gzipped parallel load jobs).
    N concurrent range pipes feed a staging table that is swapped in atomically.
    Atomic (readers never see a partial load), 0-row-guarded (an empty source never
    wipes a good table), and memory-bounded (streams with TCP backpressure).

    Multi-table runs share ONE pipe budget — the same number a single-table run
    gets, so peak memory stays at the single-table ceiling no matter how many
    tables move. Tables run largest-first over shared connection pools: big tables
    take many pipes, small ones take one and overlap. Destination tables keep
    their source names. If some tables fail, the rest keep going and a
    :class:`MultiTransferError` is raised at the end — its ``report`` lists every
    table's outcome, and the successful ones are already committed.

    Full guide: https://github.com/apitap/apitap-lib/blob/main/docs/usage.md

    Args:
        src: Source URL, e.g. ``postgres://user:pass@host:5432/db`` or
            ``mysql://user:pass@host:3306/db``.
        dst: Destination URL (Postgres or ClickHouse).
        table: One source table, optionally schema-qualified (``public.events``).
        tables: A list of source tables — moved in one call through one budget —
            or a ``{table: mode}`` dict giving EACH table its own mode in one
            call (e.g. ``{"orders": "log_based", "dim_date": "replace"}``).
            The dict form partitions by mode: bulk modes run through the
            shared-budget pipeline; all ``log_based`` tables share ONE
            replication slot (one publication, one drain pass, one snapshot-
            pinned group bootstrap, one watermark — a CDC group fails as a
            unit). A plain list with ``mode="log_based"`` is the all-CDC
            version of the same group.
        schema: Move EVERY base table of this schema — pass the name explicitly
            (Postgres: ``schema="public"``; MySQL: the database, e.g.
            ``schema="mydb"``). Postgres also brings materialized views, and
            skips partition/INHERITS children whose parent is in the same schema
            (the parent's scan covers their rows). apitap's own
            ``*__apitap_staging``/``_apitap_state`` artifacts never travel.
        dest_table: Destination table; defaults to ``table``. Single-table only.
        parallel: Concurrent range pipes (multi-table: the shared budget); default
            auto — a route-specific CPU heuristic capped by the cgroup's memory
            limit. An explicit value is never overridden.
        cursor: Numeric column to range-split on; default auto-detects the integer
            primary key. PK-less Postgres tables fall back to TID ranges; other
            sources to a single stream. Multi-table: applies to every table, so
            leave it auto unless all tables share the column.
        chunk_bytes: Bytes coalesced per send (default 4 MiB).
        mode: ``"replace"`` (default, full refresh + atomic swap), ``"append"``
            (incremental: only rows with cursor past the destination's current
            ``max(cursor)`` are loaded — stateless, the watermark lives in the data;
            bootstraps as replace when the table doesn't exist), ``"merge"``
            (Postgres destinations: incremental upsert by the destination's
            PRIMARY KEY), or ``"log_based"`` (batch CDC from a Postgres
            (logical replication) or MySQL/MariaDB (binlog) source — every change incl.
            deletes and TRUNCATEs, drained per scheduled run into Postgres,
            ClickHouse, MySQL, BigQuery or Iceberg; first run bootstraps
            snapshot-pinned, the watermark commits atomically with the data, and
            a table list shares ONE replication slot. BigQuery needs a billed
            project — CDC applies row-level DML the free tier rejects). Incremental modes require a cursor
            (integer or timestamp column). Append assumes the cursor is
            monotonic with COMMIT order — for update-prone or
            concurrently-written tables use merge with an ``updated_at``
            cursor. See docs/usage.md.
        engine: ClickHouse destinations only. Engine of the table apitap creates —
            any MergeTree-family spelling, Replicated included: ``"MergeTree"``
            (default), ``"ReplacingMergeTree(ins_dt)"``,
            ``"ReplicatedReplacingMergeTree(ins_dt)"`` (path-less: requires
            ``on_cluster``, ClickHouse mints the ``{uuid}`` ZooKeeper path only
            for ON CLUSTER DDL), … Columns named in the engine arguments are
            declared non-nullable. With ``mode="append"``, an existing
            destination is the structural authority: apitap appends into it
            as-is and only checks that the engine family, arguments, and
            ``order_by`` agree. With ``mode="replace"`` the table is rebuilt
            with this engine (an existing explicit-ZooKeeper-path Replicated
            table can't be replaced — the shadow copy would collide; use append
            or drop it first).
        order_by: ClickHouse destinations only. ORDER BY of the created table,
            e.g. ``"id"`` or ``"client_id, id"``; default = the cursor column.
            Strongly recommended with Replacing engines (it is the dedup key).
        on_cluster: ClickHouse destinations only. Run the table DDL
            ``ON CLUSTER`` this cluster. Requires a ``Replicated*`` engine so the
            data reaches the other replicas through replication.
        durable: Postgres destinations only. ``False`` loads through an UNLOGGED
            table — skipping WAL roughly halves the destination's write cost — and the
            swapped-in table REMAINS unlogged: Postgres truncates it during crash
            recovery until you run ``ALTER TABLE … SET LOGGED``. Leave ``True`` unless
            the destination is rebuildable scratch data. Other destinations ignore it.
        partition_by: Analytical destinations (ClickHouse, BigQuery). PARTITION
            BY of the table apitap creates. Default = MONTHLY on the changelog's
            own ``_apitap_at``, because **BigQuery caps the number of partitions
            per table**: daily partitions run out in roughly a decade or three
            depending on the cap in force, monthly in centuries — and a
            changelog is meant to live a long time.
            Partitioning does not speed up the ``__current`` view (it scans
            every version per key by design); it buys RETENTION (drop partitions
            older than N months) and time-range audit queries. ClickHouse takes
            the expression verbatim; BigQuery takes a COLUMN and can only
            partition on DATE/TIMESTAMP/DATETIME — never a STRING, so
            ``_apitap_op`` is refused there and belongs in the cluster key
            instead. The emitted DDL always lands MONTHLY
            (``DATE_TRUNC``/``TIMESTAMP_TRUNC``/``DATETIME_TRUNC``); a DATE
            column is not used bare, because bare is daily. Ignored when the
            table already exists.

            Give it a COLUMN NAME and it means monthly on that column, the
            same way on both engines::

                partition_by="created_at"

            For a MULTI-TABLE run where each table has its own time column,
            pass a dict — same spelling, one entry per table::

                apitap.transfer(src, dst,
                    tables=["orders", "events", "audit"],
                    mode="log_based", changelog=True,
                    partition_by={"orders": "created_at",
                                  "events": "occurred_at"})
                    # "audit" is not listed -> monthly on _apitap_at

            Keys are matched against the name you passed, the resolved
            ``schema.table``, and the bare name, so ``"orders"`` and
            ``"public.orders"`` both work. Before anything is written, every
            member's clause is checked against that table's real columns — a
            column only some tables own is refused with nothing bootstrapped,
            rather than tearing the group.

            Anything that is NOT a plain column name is treated as a verbatim
            ClickHouse expression (``"toStartOfWeek(ts)"``,
            ``"(toYYYYMM(ts), region)"``) — the escape hatch for a granularity
            other than a month. BigQuery takes column names only.
        changelog: ``mode="log_based"`` into an ANALYTICAL destination
            (ClickHouse, BigQuery). ``False`` (default) keeps the destination a
            REPLICA of the source — the window is applied with delete+insert or
            one MERGE, so the table holds current state only. ``True`` makes it a
            CHANGELOG: every change is APPENDED with ``_apitap_op``
            (``I``/``U``/``D``), ``_apitap_lsn``, ``_apitap_seq`` and
            ``_apitap_at``, nothing is ever updated or deleted, and a companion
            ``<table>__current`` view derives the current state. Analytical
            stores are built for appends, so this is both faster and gentler:
            BigQuery loses its per-window MERGE job floor (a window becomes a
            load job plus one ``INSERT … SELECT``) and ClickHouse stops writing
            mutations entirely. BigQuery still needs a **billed** project — an
            ``INSERT`` is row-level DML, which sandbox projects reject. On
            replay ``<table>__current`` stays correct, but the LOG is
            at-least-once: on ClickHouse the append and the watermark are two
            statements, and window boundaries are not reproducible, so a crash
            between them leaves duplicate history under a NEW ``_apitap_lsn``.
            Row stores (Postgres,
            MySQL) and Iceberg REFUSE it loudly rather than quietly hand back a
            replica; every bulk mode ignores it.
        slots: ``mode="log_based"``, multi-table, Postgres sources only —
            an int, or ``"auto"`` to derive N from the cgroup CPU quota (one
            slot per ~0.25 core, clamped to the table count and 8; measured:
            2 slots at 0.5 core delivered ~2.96M changes/min).
            split the tables across N replication slots and drain them
            CONCURRENTLY. Postgres decodes each slot in ONE walsender process
            that saturates a core long before apitap does; on the measured
            100-table / 100M-change rig, ``slots=4`` took the drain from
            121,789 to 278,947 changes/s (2.29x, verified per table). Not
            linear: every slot decodes the whole WAL and keeps only its own
            tables, so gains flatten past ~4-16 slots. The source pays one
            busy core per slot, each slot holds WAL independently, and
            ``max_replication_slots`` must cover N. Groups are cut
            deterministically from the sorted table list, so re-runs resume
            the same slots; CHANGING ``slots`` renames them all, which is
            refused loudly until the old state is cleared. Rejected for bulk
            modes, single-table runs, and MySQL sources (one binlog stream).
    """
    _pb_global, _pb_map = _split_ddl(partition_by, "partition_by")
    _ob_global, _ob_map = _split_ddl(order_by, "order_by")
    if (_pb_map or _ob_map) and table is not None:
        raise ValueError(
            "partition_by/order_by as a dict is for multi-table runs — a "
            "single table=… run takes a plain string"
        )
    picked = sum(x is not None for x in (table, tables, schema))
    if picked != 1:
        raise ValueError(
            "pass exactly one of table=…, tables=[…], schema=… "
            f"(got {picked} of them)"
        )

    if table is not None:
        rows, elapsed_ms, used = _transfer(
            src,
            dst,
            table,
            dest_table=dest_table,
            parallel=parallel,
            cursor=cursor,
            chunk_bytes=chunk_bytes,
            durable=durable,
            mode=mode,
            engine=engine,
            order_by=_ob_global,
            on_cluster=on_cluster,
            partition_by=_pb_global,
            partition_by_per_table=_pb_map,
            order_by_per_table=_ob_map,
            changelog=changelog,
            slots=slots,
        )
        return TransferReport(rows=rows, elapsed_ms=elapsed_ms, parallel=used)

    if dest_table is not None:
        raise ValueError(
            "dest_table applies to single-table transfers — multi-table runs "
            "keep the source names"
        )
    specs = None
    if isinstance(tables, dict):
        specs, tables = [(t, m) for t, m in tables.items()], None
    elapsed_ms, budget, raw = _transfer_many(
        src,
        dst,
        tables=tables,
        schema=schema,
        specs=specs,
        parallel=parallel,
        cursor=cursor,
        chunk_bytes=chunk_bytes,
        durable=durable,
        mode=mode,
        engine=engine,
        order_by=_ob_global,
        on_cluster=on_cluster,
        partition_by=_pb_global,
        partition_by_per_table=_pb_map,
        order_by_per_table=_ob_map,
        changelog=changelog,
        slots=slots,
    )
    results = tuple(
        TableResult(table=t, rows=r, elapsed_ms=e, parallel=p, error=err)
        for (t, r, e, p, err) in raw
    )
    report = TransferReport(
        rows=sum(t.rows for t in results if t.error is None),
        elapsed_ms=elapsed_ms,
        parallel=budget,
        tables=results,
    )
    failed = [t for t in results if t.error is not None]
    if failed:
        ok = len(results) - len(failed)
        lines = "\n".join(f"  {t.table}: {t.error}" for t in failed)
        raise MultiTransferError(
            f"{len(failed)} of {len(results)} tables failed "
            f"({ok} succeeded and ARE committed — see .report):\n{lines}",
            report,
        )
    return report
