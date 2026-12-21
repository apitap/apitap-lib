# `apitap.sql()` & `apitap.read()` Grammar and Rewrite Guide (`0.73.3`)

## 1. `apitap.sql()` — Supported SQL vs Mandatory Rewrites

```python
apitap.sql(
    query: str,
    *,
    sources: dict[str, str],
    dest: str | None = None,
    table: str | None = None,
    mode: str | None = None,   # None | "replace" | "log_based"
) -> apitap.SqlResult | apitap.TransferReport
```

Each server only filters and streams its own table's columns, and `iceberg://` tables stream directly from Parquet object storage over sparse HTTP Range reads; apitap executes the join, staged CTEs/subqueries, and exact `i128` decimal aggregations in Rust inside cgroup-bounded memory (all 22 TPC-H queries pass in `0.5 vCPU / 256 MB`, and on `v0.73.3` all 11 Amazon S3 Tables queries up to `100M × 50M × 1M × 100K` pass bit-exact on `0.5 vCPU / 256 MiB` AWS ECS Fargate: `10.08 s` manifest-pruned `100M` slice, `45.31 s` `100M × 50M` join, `52.06 s` 4-way monster join).

### Supported Constructs
- **Tables & Joins**: Single table, 2 tables joined on an integer key, or star schema of 3+ tables joined on 1- or 2-column integer keys (`INNER JOIN ... ON a.k = b.k`, or `LEFT JOIN ... GROUP BY <preserved_table_key>`). CSV/Sheets/GitHub text keys are parsed as integers; DB text join keys are refused.
- **Filters (`WHERE`)**: `=`, `<>`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `IN`, `LIKE`, `IS [NOT] NULL`, `AND`/`OR`/`NOT`, date/timestamp literals, cross-table `OR`, cross-table numeric/date/timestamp comparisons (`l.shipdate > o.orderdate`).
- **Subqueries & CTEs**: `WITH` CTEs (including nested), `IN` / `NOT IN` / `EXISTS` / `NOT EXISTS (SELECT ...)`, scalar subqueries, correlated scalar subqueries used in NULL-rejecting comparisons.
- **Expressions & Aggregations**: `+ - * /`, single-table `CASE WHEN ... THEN ... END`, `EXTRACT(YEAR|QUARTER|MONTH|WEEK|DAY|DOW|ISODOW|DOY|HOUR|MINUTE FROM col)`, `date_trunc('unit', col)`, `SUM`, `COUNT(*)`, `COUNT(col)`, `COUNT(DISTINCT col)`, `MIN`, `MAX`, `AVG`, `GROUP BY`, `HAVING`, `ORDER BY`, `LIMIT`.

### Refused Constructs & Exact Working Rewrites

| Refused SQL | Why | Rewrite That Runs Today |
|---|---|---|
| `SELECT *` (anywhere, even in a CTE/subquery) | Engine projects only named columns over the wire | Name explicit columns: `SELECT id, customer_id, amount FROM pg.orders` |
| `LIMIT 20 OFFSET 40` / `FETCH` | Offset pagination not in SQL planner | Query `LIMIT 60` and slice in Polars: `.to_polars().slice(40, 20)` |
| `UNION` / `UNION ALL` | Set ops not implemented | Run two `apitap.sql()` calls and `pl.concat([df1, df2])` (add `.unique()` for `UNION`) |
| Aggregates touching two joined tables (`SELECT m.g, MIN(p.x), MAX(m.y) FROM pg.p JOIN my.m ...`) | Single-stage join aggregates read one fact table | Join columns in a CTE first, then aggregate the CTE: `WITH j AS (SELECT m.g AS g, p.x AS x, m.y AS y FROM pg.p p JOIN my.m m ON p.id = m.id) SELECT g, MIN(x), MAX(y) FROM j GROUP BY g` |
| `GROUP BY id % 4` or `GROUP BY CASE ... END` | Group keys must be columns, `EXTRACT`, or `date_trunc` | Compute the bucket on the result DataFrame in Polars, or expose a view in the source DB |
| Join on `VARCHAR` / `UUID` DB column | `apitap.sql` direct-address key maps require integer keys | Stream both sides into Polars: `apitap.read(pg, "a").lazy().join(apitap.read(my, "b").lazy(), on="uuid_key").collect(engine="streaming")` |
| `ROUND(...)` or window functions (`ROW_NUMBER() OVER ...`) | Scalar math/window post-processing not in SQL planner | Apply `.with_columns(...)` in Polars on the aggregated `df` |

### Incremental Materialized Views (`mode="log_based"`)
- Requires `dest=` and `table=`.
- Works over 1 Postgres table or a Postgres × MySQL join with `SUM` / `COUNT` / `AVG` (`MIN`/`MAX` refused because deletes cannot recompute extrema without rescanning).
- Postgres source tables require `REPLICA IDENTITY FULL`.
- Local view state is stored in `APITAP_STATE_DIR` (default `~/.apitap/views`).

---

## 2. `apitap.read()` — Zero-Copy Streaming & Pushdown Rules

- Supported sources: `postgres://` (`postgresql://`), `mysql://`, and `iceberg://` (AWS S3 Tables, AWS Glue, GCP BigLake, Cloudflare R2, Snowflake Open Catalog, Databricks Unity, Lakekeeper, Polaris).
- `.to_polars()` / `.to_arrow()` / `.to_pandas()` materialize into RAM using one large Rust batch per pipe (fastest when result fits in RAM).
- `.lazy()` registers a Polars IO plugin (`pip install polars pyarrow`):
  - **Column projection pushdown**: Always pushed — referencing 2 of 30 columns only serializes and decodes those 2 columns.
  - **Filter pushdown**: Conservatively pushes `+ - *`, numeric/date/boolean comparisons, string equality (`=`), and `AND`/`OR` into server SQL `WHERE` while re-applying the full Polars filter client-side for exactness. String `!=` / `<` / `>` and `Float32` comparisons stay client-side so server collations never silently drop rows Polars would keep.
- `.to_parquet(path, compression="zstd", row_group_bytes=None)`: Reserves writer memory from the engine's pipe planner so even 10M–50M row tables dump cleanly inside a `256 MB` container.
