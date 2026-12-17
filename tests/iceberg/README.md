# Iceberg SQL regression

`fixture.py` uses Spark 3.5.6, Iceberg 1.10.0, and SQLite JDBC 3.46.1.3 to create Parquet tables and query specific snapshots. Each case records the original metadata file and Spark rows. The TiDB test serves that metadata through a local REST Catalog and compares the rows returned by a three-part table reference.

The comparison covers v1 reads, both v2 row delete encodings, equality deletes with the delete key omitted from the projection, schema and partition evolution, NULL, decimal, binary, dates, and both timestamp types. Date-range cases check day-to-month partition evolution, position deletes, unpartitioned files with missing date metrics, and Parquet row-group pruning with the same selected file. The SQL and Catalog tests also check statement-level snapshot consistency, new snapshots between prepared executions, SELECT grants and revocation, bearer credential rotation, caller deadlines, missing files, cancellation, and write rejection.

Partition pruning cases retain files written with different date, bucket, and integer
truncate transforms. They verify Spark row parity and the number of scan tasks.
The live smoke test also checks that filtering reduces file opens through S3.

Run from the repository root with Java 17, Go from `go.mod`, and Python with `pyspark==3.5.6` installed. Place the Iceberg Spark 3.5 Scala 2.12 runtime and SQLite JDBC jars listed in the workflow in one directory.

```sh
fixture_dir=$(mktemp -d)
python tests/iceberg/fixture.py "$fixture_dir" --jars-dir /path/to/jars
TILAKE_ICEBERG_FIXTURE_DIR="$fixture_dir" go test -tags=intest -count=1 -v \
  -run '^(TestIceberg|TestCatalogReadOnlyOrigin)' ./pkg/config ./pkg/icebergcatalog ./pkg/executor/test/showtest
```

Iceberg prepared statements resolve Catalog metadata at each execution and bypass the plan cache. Explicit transactions and locking reads return the autocommit SELECT error. Registered tables are tested with anonymous and authenticated Catalogs. Object storage coverage uses a local S3-compatible HTTP fixture.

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
the allowance is occupied. A finished or closed scan returns its share. S3 I/O
has a separate concurrent request limit. TiDB accounts for Arrow scan allocations
against the statement's memory tracker at batch handoff.

## Manage a REST Catalog with SQL

An administrator with `ICEBERG_CATALOG_ADMIN` (or `SUPER`) can connect an
HTTPS REST Catalog. Use an S3 `DATA_ROOT` that covers the table locations.
TiDB uses the process's AWS environment or IAM role to read S3. For a REST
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
a Catalog. `SHOW DATABASES` and `SHOW TABLES` scoped to the Catalog show only
namespaces and tables the reader can access. Use the remote namespace's exact
spelling. The three-part form addresses top-level namespaces. Use table aliases
to qualify columns when joining tables of the same name.

```sql
SHOW DATABASES IN sales_lake;
SHOW TABLES IN sales_lake.sales;
DESC sales_lake.sales.orders;

SELECT c.region, COUNT(*)
FROM sales_lake.sales.orders AS o
JOIN app.customers AS c ON c.id = o.customer_id
GROUP BY c.region;
```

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

## Connect to Hive Metastore

Use the Thrift endpoint of a Hive Metastore that serves the unframed binary
protocol without SASL. The URI defaults to port 9083.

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
a REST Catalog. `WAREHOUSE` and `AUTH_PROFILE` configure REST connections.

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

## End-to-end read-only smoke test

Generate the Spark fixture with the additional `--stage-smoke-s3` flag. The smoke test uses Python 3 with boto3, OpenSSL, a MySQL-compatible command-line client, and compatible RustFS, TiDB, PD, and TiKV binaries. Put `tidb-server` built from this checkout, `pd-server`, and `tikv-server` in one directory.

```sh
python tests/iceberg/readonly_smoke.py --fixture-dir "$fixture_dir" --bin-dir /path/to/bin --rustfs /path/to/rustfs
```

The command starts an isolated loopback cluster and an HTTPS REST Catalog. It connects two named Catalogs with same-named tables and queries Spark-written data through the MySQL protocol. It exercises per-table grants, revocation, Catalog isolation and JOINs across both Catalogs and TiKV. It then publishes a snapshot with a position delete and atomically replaces the Catalog token file. The test checks the snapshot list before and after publication and compares both explicit versions with Spark. The same session executes the prepared statement again and checks that it sees the deletion and bypasses the plan cache. The command shuts down its servers and prints the temporary directory containing the logs.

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

Generate the fixture with `--stage-smoke-s3`, then run `readonly_smoke.py`
with a TiDB/PD/TiKV `--bin-dir` and `--rustfs`. It writes full on/off plans,
scan counters, and rows to `runtime-results.json` in its output directory.
The report stores an exact `build_keys` count as an integer and a lower bound
such as `">4096"` as a string.
For the repeated I/O and concurrent point-read benchmark, see
[`mixed_join/README.md`](mixed_join/README.md).

### OceanBase V5.0.1 comparison

`oceanbase_join_compare.py --help` captures same-fixture SQL results and plans
for a join-only filter, an explicit lake filter, and a full baseline that scans
the Iceberg data column without any JOIN or filtering. TiDB runs the static
variant with runtime pruning off. If the engine does not push an explicit
predicate into Iceberg, treat it as a SQL-only control. Populate
read-only lab endpoint mappings for `tidb` and `oceanbase`, each with `host`,
`port`, `user`, optional `password_env` and `tls_ca`, and a `cases` object
keyed by the fixture case name with `lake`, `dimension`, and `snapshot`.
Provision each external table using that fixture's immutable snapshot metadata
and fill `dimension(k,grp)` using the corresponding `values_sql` in
`runtime-cases.json` beside `cases.json`. If the target cannot pin the source
or apply the same string equality, leave the comparison unverified rather than change the SQL
meaning. Clear or document caches; do not reuse a window with another query.
Reconcile the recorded query windows with object-store GET/range traces,
counting distinct **data** paths and bytes separately from metadata and deletes.
Seeing a filter in `EXPLAIN` alone is not evidence that the engine avoided
opening files. An OceanBase V5.0.1 Iceberg test endpoint is still required.

### Layered scan I/O diagnostics

`EXPLAIN ANALYZE` separates logical manifest-list/manifest opens and bytes,
actual unique data paths read, and Parquet footer range calls/bytes/wait.
`footer_profiled_files` is coverage for the row-group diagnostics. The
`row_groups_touched` counter counts overlapping read ranges on profiled data
files, not row groups decoded or skipped by a predicate. Unrecognized or
oversized footers are not profiled. Only use full vs filtered differences
when both scan the same set of files and have complete profiling coverage.

Run `readonly_smoke.py --trace-object-reads ...` to compare those counters
with real RustFS GET and Range requests on an isolated loopback cluster. The
trace keeps object paths, response sizes and ranges, not auth headers. It also
records the hash probe input rows separately from the scan I/O counters.

Non-partitioned signed INT/BIGINT SQL ranges and small constant `IN` lists can
use Iceberg file bounds and Parquet statistics. The default applies only to
stable Iceberg field types with no initial defaults in retained schemas.
`SET tidb_iceberg_integer_pushdown=OFF` isolates this new static path for
controlled testing; existing partition/date predicates and runtime pruning
remain available. TiDB still evaluates the original SQL predicates.

A local inner hash JOIN can also use a complete signed integer build-key set
against min/max for a **non-partitioned** Iceberg field. An unknown, invalid
or incomparable file metric cannot remove data. Older schemas with a
missing field or different physical type use the normal SQL path.

For up to 32 complete non-partitioned integer build keys, retained tasks
can apply the runtime set as a Parquet row-group and row predicate. It is
combined with the original static predicate; TiDB still checks the JOIN.
The reader's original row-position tracking keeps position deletes correct.
`runtime_row_group_filter: true` describes eligibility, not proof of I/O
savings; use the same-file A/B row-group range and byte measurements.

The large-key fixture contrasts a >4096-key build clustered in one Iceberg
bucket against a reduced-key projection oracle and a key in every bucket.
The oracle uses fixture knowledge to preserve the exact JOIN result. It is
not a SQL rewrite that can be assumed correct on arbitrary data. For small
bucket domains, an exact partition bitmap uses fewer bits and has no false
positives; Bloom is not enabled merely because the raw key count is large.

For repeated-view metadata analysis, add `--profile-metadata` with
`--trace-object-reads`. It runs no-cache, manifest-only and footer-only
controls. The experiment uses a bounded proxy cache only for immutable test
objects over loopback; it does not install a cache in TiDB or claim to test
cold storage. Check actual upstream requests as well as latency. Footer
warm scans had the strongest request savings in the many-small-file fixture;
consider them first, but require a reliable object validator and a
cross-authorization revalidation design before production use.

To opt in to the bounded S3 Parquet footer cache, set
`[iceberg].footer-cache = true` on a TiDB test instance. It defaults to off.
Every data-file open still reaches S3 with the current request identity. A
footer cache lookup is keyed by catalog access scope, S3 endpoint, object,
size, version (when provided), and ETag from that successful open. Both
footer misses and data Range reads condition on the opened ETag and check
the response version. If the current object changes, the reader can fetch
the opened version when S3 retains it and the reader has access. Otherwise
the scan reports the object change. Local files and objects without a
usable validator bypass the cache. It does not cache S3
credentials, open handles, or data pages. Each process is limited to 16 MiB
and 1,024 cache entries including the key-charge approximation. Official
read-only data objects should still be immutable as required by Iceberg.
