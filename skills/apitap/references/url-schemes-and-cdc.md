# Connection URLs, Route Matrix & Batch CDC Reference (`apitap 0.73.3`)

## 1. All Supported Connection URLs

Always percent-encode credentials before embedding in URLs:
```python
from urllib.parse import quote
pw = quote(raw_password, safe="")  # encodes '/', '@', ':', '?', '#'
```

### Sources (6)
- **PostgreSQL**: `postgres://user:pass@host:5432/dbname` (or `postgresql://`)
  - Query params: `sslmode=disable|prefer|require|verify-full`, `sslrootcert=/path/ca.pem`. (`verify-ca` is refused by name.)
- **MySQL / MariaDB**: `mysql://user:pass@host:3306/dbname`
  - **TLS rule (0.55.1+)**: Loopback (`localhost`, `127.0.0.1`, `::1`) defaults to cleartext; **any non-loopback host defaults to `ssl-mode=verify_identity`**.
  - Query params: `ssl-mode=disabled|preferred|required|verify_identity`. (`verify_ca` is refused on sources.)
- **ClickHouse** (into ClickHouse destination): `clickhouse://user:pass@host:8123/dbname` or `clickhouse+https://user:pass@host:8443/dbname` (HTTP/HTTPS port, not TCP 9000).
- **Google Sheets**: `gsheets://<spreadsheet_id>?credentials=/path/service-account.json`
  - Each tab is a table (all-text, `mode="replace"` only). Pass `schema="*"` to copy every tab.
- **GitHub Repo CSVs**: `github://<owner>/<repo>[/subdir]?ref=main`
  - Each `.csv` file is a table (all-text, `mode="replace"` only). Uses `GITHUB_TOKEN` env var if set. Pass `schema="*"` to copy all CSVs.
- **GitHub REST API**: `github+api://<owner>/<repo>`
  - Typed tables (`issues`, `pulls`, `commits`, `releases`, `stargazers`, `forks`, `contributors`, `branches`, `tags`, `milestones`, `events`, `workflows`, `workflow_runs`). Supports `replace`, `append`, `merge`.

### Destinations (7)
- **PostgreSQL**: `postgres://user:pass@host:5432/dbname`
  - Modes: `replace`, `append`, `merge`, `log_based`.
  - `durable=False` loads into an `UNLOGGED` table (~30–50% faster destination writes; remains `UNLOGGED` until `ALTER TABLE ... SET LOGGED`).
- **MySQL**: `mysql://user:pass@host:3306/dbname?ssl-mode=required`
  - Modes: `replace`, `append`, `log_based`.
  - Server requirement: `local_infile=ON` (`SET PERSIST local_infile=1` on MySQL 8.4, otherwise `LOAD DATA LOCAL INFILE` cannot proceed). `ssl-mode=preferred` is refused on MySQL destinations (choose `disabled`, `required`, `verify_ca`, or `verify_identity`).
- **ClickHouse**: `clickhouse://user:pass@host:8123/dbname` or `clickhouse+https://user:pass@host:8443/dbname`
  - Modes: `replace`, `append`, `log_based` (plus `changelog=True` for append-only `_apitap_op` audit history + `<table>__current` view).
  - DDL kwargs: `engine="MergeTree"` (or `"ReplacingMergeTree(updated_at)"`, `"ReplicatedMergeTree"`), `order_by="tenant_id, id"` (or `{table: clause}` dict), `on_cluster="cluster_name"` (required for path-less `Replicated*` engines), `partition_by="created_at"`.
  - Behind Nginx/Cloudflare with body size limits (`413 Payload Too Large`): set `os.environ["APITAP_CH_MAX_BODY"] = "4M"`.
- **BigQuery**: `bigquery://<project>/<dataset>[?credentials=/path/service-account.json]`
  - Falls back to `GOOGLE_APPLICATION_CREDENTIALS` (file path or inline JSON) and automatic **Google Cloud Run / GCE / GKE Metadata Server ADC** (`http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token`).
  - Modes: `replace`, `append`, `log_based` (plus `changelog=True`, `partition_by="created_at"`).
  - Note: Bulk modes (`replace`, `append`) use free load jobs (work on BigQuery sandbox without billing). `mode="log_based"` uses DML (`MERGE`, or `INSERT ... SELECT` with `changelog=True`) and requires a billed GCP project.
- **Google Cloud Storage**: `gcs://<bucket>[/prefix]?format=parquet[&credentials=/path/service-account.json]`
  - Falls back to `GOOGLE_APPLICATION_CREDENTIALS` (file path or inline JSON) and Cloud Run / GCE Metadata Server ADC. `format=parquet` or `format=csv` (`.csv.gz`). `mode="replace"` only.
- **S3-Compatible Object Storage (AWS S3, MinIO, Cloudflare R2, OVH, Hetzner, Scaleway)**:
  - `s3://<bucket>[/prefix]?format=parquet[&endpoint=http://127.0.0.1:9000&region=us-east-1&access_key_id=...&secret_access_key=...]`
  - Falls back to `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` / `AWS_SESSION_TOKEN` / `AWS_REGION`, and automatic **AWS ECS / Fargate Task Role & EKS Pod Identity** credentials (`AWS_CONTAINER_CREDENTIALS_FULL_URI` or `http://169.254.170.2${AWS_CONTAINER_CREDENTIALS_RELATIVE_URI}`, auto-refreshed within 5 min of expiration). SigV4 signed in Rust (no `boto3`). `mode="replace"` only (publishes generational `part-<gen>-NNNNN.parquet`).
- **Apache Iceberg (Any REST Catalog: AWS S3 Tables, AWS Glue REST, GCP BigLake, Lakekeeper, Polaris, Nessie, R2 Data Catalog)**:
  - Generic / self-hosted: `iceberg://<catalog-host:port>/<namespace>[/<child>]?warehouse=<wh>&endpoint=<s3-endpoint>&region=us-east-1&access_key_id=...&secret_access_key=...&token=<bearer>&base=<prefix>&tls=0|1&int_encoding=plain|delta`
  - **AWS S3 Tables** (auto-detects `auth=sigv4`, `signing_name=s3tables`, `region`, `base=iceberg`, and `X-Iceberg-Access-Delegation: vended-credentials`):
    `iceberg://s3tables.<region>.amazonaws.com/<namespace>?warehouse=arn:aws:s3tables:<region>:<account>:bucket/<table-bucket>` (uses URL params, `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY`/`AWS_SESSION_TOKEN`, or AWS ECS/Fargate Task Role automatically).
  - **AWS Glue Iceberg REST** (auto-detects `auth=sigv4`, `signing_name=glue`, `region`, `base=iceberg`, and vended/IAM S3 credentials):
    `iceberg://glue.<region>.amazonaws.com/<namespace>?warehouse=<account_id_or_catalog>[&location=s3://<bucket>/<prefix>]` (when creating new tables on Glue Data Catalog, `&location=s3://...` sets the namespace/table S3 prefix, or falls back automatically to an existing Glue database's `LocationUri` / `properties.location`; supports AWS ECS/Fargate Task Role zero-key auth).
  - **GCP BigLake Iceberg REST (`gs://`)** (auto-detects `base=iceberg/v1/restcatalog`, OAuth2 `cloud-platform` Bearer auth, `x-goog-user-project`, vended `gcs.oauth2.token`, `gs://` storage, and multi-level namespaces):
    `iceberg://biglake.googleapis.com/<namespace>[/<child>]?warehouse=gs://<bucket>[&credentials=/path/sa.json][&project=<gcp-project-id>]` (or `&project=<gcp-project-id>&token=<oauth2-token>`, or zero-key on Cloud Run / GCE via Metadata Server ADC with automatic `project-id` discovery).
  - Explicit cloud auth overrides: `auth=none|bearer|sigv4|gcp`, `signing_name=s3tables|glue|execute-api`, `signing_region=<region>`, `access_delegation=vended-credentials|none`.
  - Modes: `replace` (overwrite snapshot), `append` (append snapshot), `merge` (equality-delete row-delta snapshot; single- or composite-column PK), `log_based` (CDC snapshot commits: single- or composite-column PK multi-column `equality_ids` deletes, automatic schema evolution for `ADD COLUMN`, `DROP COLUMN`, and safe Iceberg v2 widenings `int→long`, `float→double`, `decimal(p1,s)→decimal(p2,s)`, 1-commit batched multi-window drains inside `256 MB`, and Iceberg v2 manifest column `lower_bounds`/`upper_bounds` + `value_counts`/`null_value_counts`/`nan_value_counts`).
  - Watermarks commit inside Iceberg snapshot properties (`apitap.watermark.<source>`). Leave `int_encoding=plain` (default) if Spark with Iceberg < 1.10 reads the table; `int_encoding=delta` is opt-in for DuckDB/PyIceberg/PyArrow/Iceberg >= 1.10.

---

## 2. Batch CDC (`mode="log_based"`) Server Checklists

### PostgreSQL Source
- `wal_level = logical`, adequate `max_replication_slots` and `max_wal_senders`, and `max_slot_wal_keep_size` set to protect disk if a cron/Airflow schedule is paused.
- Role needs `REPLICATION` + `SELECT` on tables + privilege to `CREATE PUBLICATION` (table ownership or DB `CREATE`).
- Tables must have a `PRIMARY KEY` (`REPLICA IDENTITY NOTHING` is refused with exact `ALTER TABLE` instructions). Partitioned tables require PG 13+ (pass the parent table name).
- Multi-table list `tables=["a", "b", "c"]` shares **1 replication slot** and lands at one consistent LSN per window. Pass `slots="auto"` (or `slots=4`) on high-throughput multi-table groups to split across N slots drained concurrently.
- To retire a pipeline permanently: `SELECT pg_drop_replication_slot('apitap_...');` on Postgres and remove its row from `_apitap_state` on the destination.

### MySQL / MariaDB Source
- `log_bin = ON`, `binlog_format = ROW`, `binlog_row_image = FULL` (compressed binlogs and `MINIMAL`/`NOBLOB` images are refused up front).
- On a read replica source: `log_slave_updates = ON`.
- User grants: `SELECT, REPLICATION SLAVE, REPLICATION CLIENT`.
- Tables need a `PRIMARY KEY`. Note: MySQL binary `JSON` columns are refused in `log_based` (use `replace` or `append`); MariaDB `JSON` (`LONGTEXT`) works in `log_based`.

### Field-Tested CDC & Destination Edge Cases
- **ClickHouse port**: Always HTTP `:8123` (`clickhouse://`) or HTTPS `:8443`/`:443` (`clickhouse+https://`), **never** TCP `:9000`.
- **Iceberg REST catalog TLS**: Named Docker hosts like `iceberg://icecat:8181/ns` default to HTTPS; pass `&tls=0` for plaintext HTTP catalogs.
- **Generated columns in `log_based`**: Refused on Postgres (`pgoutput` omits them); supported on MySQL (`binlog_row_image=FULL` carries both `VIRTUAL` and `STORED`).
- **Schema evolution in `log_based` / `merge` / `append` / `replace`**: `ADD COLUMN` auto-evolves Postgres destinations; **Apache Iceberg** destinations (`0.72.0+`) automatically evolve `ADD COLUMN` (monotonic `field_id`), `DROP COLUMN`, and safe Iceberg v2 widenings (`int→long`, `float→double`, `decimal(p1,s)→decimal(p2,s)`), while loudly refusing incompatible type changes. In **`0.73.0+`**, `iceberg://` (AWS S3 Tables, Glue, BigLake, R2, Polaris/Snowflake, Databricks Unity Catalog, Lakekeeper) is also a native streaming source for `apitap.read()` and `apitap.sql()` inside `256 MB` RAM (sparse HTTP Range Parquet projection, manifest bounds pruning, v2 equality/position deletes, schema-evolved NULL fill, and OAuth2 `credential=<client_id>:<client_secret>` `/v1/oauth/tokens`). On MySQL destinations, schema drift refuses safely while preserving the watermark until destination `ALTER TABLE` is applied.
- **MySQL destination `mode="replace"` guard**: Refuses before copying if existing MySQL destination table has `AUTO_INCREMENT` or `DEFAULT CURRENT_TIMESTAMP` (drop destination table first or use `mode="append"`).
- **Canonical ClickHouse CDC**: Either `mode="log_based", engine="ReplacingMergeTree(updated_at)", order_by="id", slots="auto"` (verify exact parity with `SELECT ... FROM tbl FINAL`) or `mode="log_based", changelog=True` (zero mutations, query `<table>__current`).
- **Iceberg interop & equality-delete verification**: Do not mix DuckDB Iceberg CTAS (`int32`) with `apitap` (`int64`) on the same table without dropping first. For Iceberg v2 equality-delete tables (`merge`/`log_based`, single- or composite-column PK), use DuckDB `>= 1.5` `iceberg_scan`, Spark/Trino with Iceberg `>= 1.10`, or raw data minus equality-delete Parquet counts (avoid DuckDB `1.4.x` `iceberg_scan`, which had an upstream under-read bug).

---

## 3. Operational Environment Variables

- `APITAP_PROGRESS`: `json` (structured 1-line JSON logs including `retained_bytes` WAL gauge), `on`, or `0`/`off`.
- `APITAP_PROGRESS_INTERVAL`: seconds between progress lines (`2` on TTY, `30` non-TTY).
- `APITAP_MEM_BUDGET`: override memory budget in shared containers (e.g. `256M`, `512M`); `APITAP_MEM_LIMIT_MB`: integer-MiB container memory limit fallback when cgroup files are unavailable (e.g. `256`).
- `APITAP_CH_MAX_BODY`: cap ClickHouse HTTP POST body size behind reverse proxies (e.g. `512K`, `4M`).
- `APITAP_SLOT_WAL_WARN`: retained WAL warning threshold (default `4G`).
- `APITAP_LEASE_TTL_SECS`: table lease TTL for SIGKILLed CDC drains (default `300`, range `30..3600`).
- `APITAP_GRACEFUL_STOP`: `1` (default: first `SIGTERM` lands current CDC window + watermark and exits cleanly) or `0`.
- **Never set `APITAP_DEBUG` in production/benchmarks** (even `APITAP_DEBUG=""` enables debug logging).
