# Query Iceberg with TiLake

Use an existing Iceberg table registered in a REST Catalog or Hive Metastore. TiLake queries external tables read-only in autocommit mode and applies TiDB table privileges. See the [build instructions](../README.md#build-and-connect) to start TiDB Server.

## Manage a REST Catalog with SQL

An administrator with `ICEBERG_CATALOG_ADMIN` (or `SUPER`) can connect an
HTTPS REST Catalog. Use an S3 `DATA_ROOT` that covers the table locations.
TiDB uses the process's AWS environment or IAM role to read S3. TiDB does not
request storage credential delegation from the REST Catalog. For a REST
Catalog that accepts bearer authentication, configure the same profile on the
serving TiDB nodes. The profile binds a token file to the HTTPS Catalog URI.

```toml
[iceberg.auth-profiles.sales_catalog]
uri = "https://catalog.example.com"
token-file = "/run/secrets/sales-catalog-token"
```

```sql
CREATE CATALOG sales_lake USING ICEBERG OPTIONS (
  URI = 'https://catalog.example.com',
  DATA_ROOT = 's3://example-warehouse/sales/',
  AUTH_PROFILE = 'sales_catalog'
);
SHOW CATALOGS;
SHOW CREATE CATALOG sales_lake;
GRANT SELECT ON sales_lake.sales.orders TO 'report_reader'@'%';
GRANT SELECT ON app.customers TO 'report_reader'@'%';
```

A user with global SELECT and GRANT OPTION can delegate table-level SELECT on
a Catalog. Readers can run `SHOW CATALOGS` without Catalog administration
privileges. Catalog administrators and users with global SELECT can see every
configured Catalog; a table-level reader sees a Catalog only if at least one
current table still matches a SELECT grant for the user or an active role.
Within a session, discovery can try the last matching table name first in its
namespace. It still lists names, reloads metadata and checks current permissions.
New sessions and misses may still need to load every table in a granted namespace.
Unavailable Catalogs or tables may be omitted from this best-effort discovery;
`SHOW CREATE CATALOG` remains administrative. `SHOW DATABASES` and `SHOW TABLES`
scoped to the Catalog show only namespaces and tables the reader can access. Use the remote namespace's exact
spelling. The three-part form addresses top-level namespaces. Use table aliases
to qualify columns when joining tables of the same name.

```sql
SHOW DATABASES IN sales_lake;
SHOW TABLES IN sales_lake.sales;
DESC sales_lake.sales.orders;
SHOW CREATE TABLE sales_lake.sales.orders;

SELECT c.region, COUNT(*)
FROM sales_lake.sales.orders AS o
JOIN app.customers AS c ON c.id = o.customer_id
GROUP BY c.region;
```

`SHOW CREATE TABLE` requires SELECT on the external table and shows its current
SQL-facing columns, types, nullability and comments. The result is for
inspection, not replayable DDL: it does not create or describe remote storage
or reproduce the full Iceberg schema.

`WAREHOUSE` is optional. Anonymous connections omit `AUTH_PROFILE`. Use
`ALTER CATALOG … SET OPTIONS (…)` to revise connection options. Changing the
URI, warehouse or data root creates a new source identity. A replaced remote
table with a different Iceberg UUID also requires a new grant. Replace the
profile's token file atomically to rotate credentials for the same source.

`DROP CATALOG sales_lake` removes the TiDB connection. Iceberg files and
tables stay under their REST Catalog. Older namespace mappings, local table
registrations and startup connection definitions have been retired. Remove their configuration keys and use the
three-part form. This release rejects persisted registrations; use a cluster
without those registrations.

## REST OAuth2 client credentials

Use an OAuth2 profile instead of a token file when the provider supports the
client-credentials grant. Configure the same profile on each serving TiDB
node. The token endpoint may be on a separate trusted HTTPS origin; OAuth2
credentials are sent only to that endpoint. Redirects are not allowed. The
provider must return an expiring Bearer token.

```toml
[iceberg.auth-profiles.polaris]
uri = "https://catalog.example.com/api/catalog"
oauth2-token-url = "https://catalog.example.com/api/catalog/v1/oauth/tokens"
oauth2-client-id = "tilake-reader"
oauth2-client-secret-file = "/run/secrets/tilake-client-secret"
oauth2-scope = "PRINCIPAL_ROLE:catalog_reader"
```

Use `AUTH_PROFILE = 'polaris'` and the profile's `URI` in `CREATE CATALOG`.
The node shares a cached token across concurrent reads, renews before expiry,
and retries one metadata request after HTTP 401 with a newly acquired token.
Replace the client-secret file atomically to rotate it. The file contents are
not persisted in SQL or returned by `SHOW CREATE CATALOG`.

## Use a dedicated S3 read role

For both REST and HMS, add a local deployment profile and use
`STORAGE_PROFILE = 'sales_objects'` in `CREATE CATALOG` or `ALTER CATALOG`.
The profile is bound to the SQL Catalog name and exact S3 `DATA_ROOT` (a trailing
slash is optional). Do not put AWS keys or IAM trust secrets in SQL. An optional
`external-id-file` supplies the IAM role's ExternalId.

```toml
[iceberg.storage-profiles.sales_objects]
catalog = "sales_lake"
data-root = "s3://example-warehouse/sales/"
region = "us-east-1"
role-arn = "arn:aws:iam::123456789012:role/TiLakeReadSales"
# external-id-file = "/run/secrets/tilake-sales-external-id"
```

TiDB's process identity must be permitted to call `sts:AssumeRole` for this
role. Give the assumed role only the S3 object reads and KMS decrypt needed
for this prefix. For isolation, **do not** give the process identity direct
reads on protected prefixes. TiLake signs metadata, manifest, file and range
reads with the resulting temporary credentials and refreshes them; a failed
assume-role does not fall back to process S3 credentials. Catalogs with no
storage profile keep the previous process-identity behavior. Changing the
SQL storage-profile name starts a new source identity and requires granting
access again; rotate credentials within the same profile instead.

## Connect to Hive Metastore

For an unframed binary Thrift endpoint without SASL, omit `AUTH_PROFILE`.
The default port is 9083. An ordered list of up to eight comma-separated
`thrift://` endpoints can point at replicas of the **same** metastore.
TiLake tries another endpoint on connection/transport failure; it does not
retry a definitive table-not-found or authorization response. Use equivalent
metadata and permissions on every endpoint; do not mix independent metastores.

```sql
CREATE CATALOG hive_lake USING ICEBERG OPTIONS (
  URI = 'thrift://metastore.example.com:9083',
  DATA_ROOT = 's3://example-warehouse/sales/'
);
SHOW DATABASES IN hive_lake;
SHOW TABLES IN hive_lake.sales;
SELECT * FROM hive_lake.sales.orders;
```

TiDB reads tables registered in the metastore with `table_type=ICEBERG`. The
metastore's `metadata_location` and all files used by the scan must be inside
`DATA_ROOT`. TiDB uses its process credentials to read S3. Use the same
table-level SELECT grants, snapshot selectors, and read-only SQL rules as for
a REST Catalog. `WAREHOUSE` is REST-only; `STORAGE_PROFILE` works with either
type of Catalog.

### Kerberos-authenticated Metastore

Bind an `AUTH_PROFILE` to the exact ordered list of endpoints in SQL. The
profile uses a TiDB principal, a local keytab, and a local `krb5.conf`.
For an endpoint with DNS name `hms-a.example.com`, the service principal
must be `hive/hms-a.example.com@EXAMPLE.COM` in the client's realm. Use the
same service name for each replica (default `hive`). No fallback to
unauthenticated Thrift occurs on negotiation failure.

```toml
[iceberg.auth-profiles.hms_reader]
uri = "thrift://hms-a.example.com:9083,thrift://hms-b.example.com:9083"
kerberos-principal = "tilake-reader@EXAMPLE.COM"
kerberos-keytab = "/run/secrets/tilake-reader.keytab"
kerberos-config = "/etc/krb5.conf"
kerberos-service = "hive"
```

```sql
CREATE CATALOG hive_lake USING ICEBERG OPTIONS (
  URI = 'thrift://hms-a.example.com:9083,thrift://hms-b.example.com:9083',
  DATA_ROOT = 's3://example-warehouse/sales/',
  AUTH_PROFILE = 'hms_reader'
);
```

TiLake currently supports GSSAPI mutual authentication with AES and SASL
QOP `auth`, not `auth-int` or `auth-conf`. QOP `auth` does not encrypt HMS RPC
payloads; deploy it on a protected network. Keytab and Kerberos configuration
changes are detected when opening a new connection.

## Historical reads

```sql
SHOW SNAPSHOTS FROM sales_lake.sales.orders;
SELECT * FROM sales_lake.sales.orders FOR VERSION AS OF 2772380552246127692;
```

Both statements require SELECT on the external table. The list contains retained versions ordered by commit time, newest first. The columns are `version`, `committed_at` (UTC with millisecond precision), `operation`, and `is_current` (1 for the current snapshot). Copy the positive decimal `version` into the query with or without quotes. Historical reads use the snapshot's rows and its recorded schema. Older snapshots without a schema ID use the current table schema. An unknown or expired version returns an error. The clause applies to one table reference, and the usual Iceberg autocommit SELECT requirements still apply.

Use an existing Iceberg tag to select a named historical snapshot:

```sql
SELECT * FROM sales_lake.sales.orders FOR VERSION AS OF 'nov_close';
SHOW ICEBERG FILES FROM sales_lake.sales.orders FOR VERSION AS OF 'nov_close';
```

Tags are case-sensitive and resolved from the same Catalog response as the
statement's other references to that table. A tag pins the referenced
snapshot and its historical schema; a missing tag or snapshot is an error.
Quoted numeric values remain snapshot IDs. Branches (including `main`) are
not accepted as tags.

Use a timestamp to query the snapshot that was current in Iceberg at that instant:

```sql
SELECT * FROM sales_lake.sales.orders FOR TIMESTAMP AS OF '2026-12-15 18:00:00';
SHOW ICEBERG FILES FROM sales_lake.sales.orders FOR TIMESTAMP AS OF '2026-12-15T10:00:00Z';
```

Timestamp selectors take a quoted SQL datetime in the session time zone or a
quoted RFC3339 timestamp with an explicit offset. Fractional seconds are
accepted. Iceberg records snapshot changes at millisecond precision, and a
timestamp equal to a change includes it. The selector follows the table's
retained snapshot log, including rollbacks, and uses the selected snapshot's
schema. If the time predates retained history, TiDB returns an error. The
usual table-level SELECT privilege and Iceberg autocommit rules apply. In a
JOIN, each timestamp selector applies to its Iceberg table reference.

## Inspect a snapshot's partitions and files

Use the snapshot ID shown in `EXPLAIN` to check which files were present in
that table version, without opening any data or row-delete file:

```sql
SHOW ICEBERG PARTITIONS FROM sales_lake.sales.orders FOR VERSION AS OF 2772380552246127692;
SHOW ICEBERG FILES FROM sales_lake.sales.orders FOR VERSION AS OF 2772380552246127692;
```

Omit `FOR VERSION AS OF` to inspect the current committed snapshot. Both
commands require the same SELECT access as reading the table and use the
configured data root. An unavailable snapshot ID returns an error, not the
latest version. An empty table returns no rows.

- `PARTITIONS` groups live entries by partition spec ID and partition values.
  It reports data, position-delete, and equality-delete file counts, plus data
  file records and bytes. `partition` is a JSON object of human-readable
  transform values, with `null` for null partition values and `{}` for an
  unpartitioned file. Old and new partition specs stay separate.
- `FILES` lists the live data and delete entries with content type, path,
  file format, physical record count and bytes. File counts and record counts are
  physical metadata: a delete entry isn't a proof that a particular row was
  deleted, and `data_records` is not a post-delete SQL row count.

Only Iceberg v1/v2 metadata is supported. Each request has a 30-second manifest
read deadline and limits of 10,000 manifests and 100,000 live files. When a
limit is exceeded it returns an error rather than a partial inventory.

## UUID, fixed bytes, and nested values

Iceberg UUID columns are exposed as canonical lower-case `VARCHAR(36)` strings.
`fixed(L)` columns retain the exact bytes as `VARBINARY` (binary `LONGBLOB` for
widths beyond the SQL `VARBINARY` limit). Neither adds a new TiDB native type.

Iceberg structs, lists, and maps are exposed as TiDB JSON values. Use
`JSON_EXTRACT` to access their contents (for example, `JSON_EXTRACT(address,
'$.city')`, `JSON_EXTRACT(items, '$[0]')`). A struct is an object and a list
is an ordered array. A map is an array of `{"key": ..., "value": ...}` entries,
so an integer key is not silently rewritten to a string. Map entry order is not
part of the SQL contract. Top-level NULL is SQL NULL; nested NULLs are JSON null;
empty objects and arrays stay empty. Nested decimals and time/date values are
strings, UUIDs are canonical strings, and binary fields are base64 strings.
Non-finite nested floats cannot be represented as JSON and produce an error.
These mappings support reading and JSON operations, not native Spark nested
SQL semantics or writes. Existing scalar mappings are unchanged.

## Metadata COUNT(*)

A plain single-table `COUNT(*)` can use the selected Iceberg snapshot's exact
file-level row counts. This covers full-table counts and supported DATE filters
that accept all rows of every selected file, such as a range covering complete
day partitions. TiDB uses normal scans for residual row filters, applicable
position or equality deletes, and other aggregate shapes. Byte-range splits
contribute their enclosing file's row count only once.

`EXPLAIN` identifies a metadata count candidate. `EXPLAIN ANALYZE` shows
`metadata_count: true, data_files_opened: 0` when metadata provides the answer.
The scan still reads the Iceberg metadata needed to plan the selected snapshot.

## Date ranges and scan diagnostics

Use ordinary SQL such as `WHERE order_date >= DATE '2026-12-08' AND order_date < DATE '2026-12-15'`.
TiDB pushes safe comparisons of Iceberg DATE columns with midnight calendar constants
through the Iceberg file and Parquet row-group filters. TiDB retains the SQL predicates
for final evaluation. Other expressions, including time-of-day bounds, still use SQL evaluation.

`EXPLAIN` displays the selected snapshot and its file filter. Candidate row, file, and byte
estimates come from that snapshot's summary or bounded manifest planning. These rows
include rows that may be dropped by deletes or remaining predicates. An unavailable or
expensive estimate falls back to the snapshot summary or TiDB's pseudo statistics.
`EXPLAIN ANALYZE` also shows planned data-file bytes, planning time, effective reader
concurrency and bytes delivered by the storage reads, including metadata and deletes.

Set `[iceberg].read-concurrency` on TiDB to choose at most 1–8 file readers per scan
(default 2). Large files and concurrent scans can reduce the effective concurrency.
TiDB counts all active file readers against a per-process allowance based on its
Go CPU limit, up to eight readers. Each scan can still start with one reader when
the allowance is occupied. Adaptive scans return slots at file boundaries and redistribute extras using
the current byte-feasible file window, not an unusable requested upper limit.
An opened scan that has not started consuming has no extra-reader demand.
A finished or closed scan returns its share. S3 I/O
has a separate concurrent request limit. TiDB accounts for Arrow scan allocations
against the statement's memory tracker at batch handoff.

To trial uneven-file scans on an analytics TiDB, set
`[iceberg].adaptive-prefetch = true` (off by default). Eligible scans admit
tasks one by one under the configured reader limit, the process reader
allowance, and a per-scan 64 MiB budget charged by the compressed file size.
A file that exceeds the byte budget runs alone. The SDK still owns Parquet
decoding; TiLake delivers each task in order. The original uneven-file path
keeps its zero-depth handoff. Redistributable whole-file scans have at most
1,024 record descriptors per file and a **scan-wide 32 MiB retained Arrow
buffer budget** for queued handoffs. Later files cannot prevent the head file
from delivering: one head batch may exceed that budget or enter a full queue.
Each active decoder may also hold one already-decoded batch waiting for
admission. Dictionaries and sliced backing buffers count toward the budget;
shared buffers across batches may be conservatively charged multiple times.
This is not a decoder-allocation, statement-memory, or RSS hard limit. Memory
accounting against the statement still runs at handoff, not on reader workers.
Early stop/cancellation joins readers and releases unconsumed records.
Existing SDK policies apply to split tasks, tasks with row deletes, repeated
paths and unknown sizes. No extra metadata or object requests are
needed to make the scheduling decision.

With adaptive prefetch enabled and no explicit `read-concurrency` (or 0),
wide unsplit scans that project a string or binary column can target up to
four readers. TiDB uses planned file bytes to decide whether there is enough
work to use more readers, without fetching column statistics. The per-scan
byte cap and process allowance still apply. `EXPLAIN ANALYZE` distinguishes
the `auto_reader_target` from the effective `readers`. Explicit limits and
deployments that leave adaptive prefetch disabled behave as before.

When the adaptive path is used, `EXPLAIN ANALYZE` shows the peak concurrent
readers and `peak_prefetch_estimated_bytes`. That byte estimate is not a Go
heap limit or a sum of Arrow allocations; use the separate Arrow and query
memory counters to observe memory.

## Hash JOIN dynamic file pruning

TiDB can skip Iceberg files before opening Parquet when a local, inner hash
join builds on TiKV rows and probes an Iceberg table. The build side must
produce a complete set of equality keys. TiDB plans the file tasks once. It
uses small, stable signed-integer identity key sets to skip data manifests
during planning. For other eligible keys it filters the planned tasks by
partition spec, then reads them with their original ranges and delete files.
A bucket collision or same-prefix key is only a file candidate; SQL still
checks every JOIN predicate.

Supported keys: signed integers (identity, bucket, truncate), strings with
exact binary equality and no space padding (`binary` or `utf8mb4_0900_bin`;
identity, bucket, Unicode truncate), DATE (identity, year, month, day), and
same-kind DATETIME/TIMESTAMP (hour). TIMESTAMP keys that map ambiguously in
the session timezone fall back. An old spec with a missing field or unknown
partition value keeps its files. The optimizer may decline to wait for a
large build when the estimated scan savings are small; runtime also falls
back on spilling, key/partition limits or high candidate coverage. This does
not add support for outer joins, TiFlash, or cross-node runtime filters.

`SET tidb_iceberg_dynamic_pruning=OFF` disables only key collection and the
additional wait in that session. Use the same SQL, snapshot, HashJoin and
build/probe direction for an A/B comparison. `EXPLAIN ANALYZE` reports:

- `files`: selected scan tasks; a file can have more than one task.
- `opens` and `read_bytes`: scan I/O including manifests and delete files.
- `data_files_opened`: distinct data paths actually opened; `data_read_bytes`:
  bytes delivered to the data reader (not HTTP retries or wire overhead).
- `runtime_pruning`, `build_keys`, `matched_partitions`, `dropped_tasks`,
  `build_wait`, and a fallback reason if applicable. `runtime_stage: manifest planning`
  marks early pruning; `dropped_tasks` counts late drops, not tasks never planned.
  Key values are not shown.
