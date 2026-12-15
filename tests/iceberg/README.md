# Iceberg SQL regression

`fixture.py` uses Spark 3.5.6, Iceberg 1.10.0, and SQLite JDBC 3.46.1.3 to create Parquet tables and query specific snapshots. Each case records the original metadata file and Spark rows. The TiDB test serves that metadata through a local REST Catalog and compares the rows returned by a registered external table.

The comparison covers v1 reads, both v2 row delete encodings, equality deletes with the delete key omitted from the projection, schema and partition evolution, NULL, decimal, binary, dates, and both timestamp types. Date-range cases check day-to-month partition evolution, position deletes, unpartitioned files with missing date metrics, and Parquet row-group pruning with the same selected file. The SQL and Catalog tests also check statement-level snapshot consistency, new snapshots between prepared executions, SELECT grants and revocation, bearer credential rotation, caller deadlines, missing files, cancellation, and write rejection.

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

An administrator with `ICEBERG_CATALOG_ADMIN` (or `SUPER`) can register an
HTTPS REST connection and map its namespaces to database names on the cluster.
Use an S3 `DATA_ROOT` covering the table locations. S3 authentication uses the
TiDB process's AWS environment or IAM role. For a REST Catalog that accepts
Bearer authentication, configure the same named profile on the serving TiDB
nodes. The profile binds the token file to the HTTPS Catalog URI.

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
ALTER CATALOG sales_lake ADD MAPPING lake_sales TO NAMESPACE ('sales');
SHOW CATALOGS;
SHOW CREATE CATALOG sales_lake;
GRANT SELECT ON lake_sales.orders TO 'report_reader'@'%';
```

`WAREHOUSE` can be supplied when the REST service requires it. An anonymous
connection omits `AUTH_PROFILE`. `SHOW CREATE CATALOG` includes the mapping
statements and the profile name. After granting table access, the reader can
use the mapped database from any TiDB node in the cluster.

```sql
SHOW DATABASES;
USE lake_sales;
SHOW TABLES;
SELECT * FROM orders LIMIT 10;
```

Use `ALTER CATALOG … SET OPTIONS (…)` to update connection options. The server
checks the connection and mapped namespaces before publishing a revision.
Changing the source URI, warehouse or data root creates new bindings that need
new table grants. Rotate a token by replacing the profile's token file.

`ALTER CATALOG … DROP MAPPING lake_sales` removes one database mapping.
`DROP CATALOG sales_lake` removes the registration and its mappings from
TiDB. The original REST Catalog continues to manage the Iceberg data and files.

## Register one table from a SQL Catalog

After creating a SQL Catalog, a user with `SUPER` can register a single existing
Iceberg table in a native TiDB database. The destination database can also
contain TiKV tables. The registration resolves its connection and credentials
through the named Catalog, even when the remote namespace has no database mapping.

```sql
CREATE EXTERNAL TABLE app.orders_ext USING ICEBERG OPTIONS (
  catalog_name = 'sales_lake',
  namespace = 'sales',
  table_name = 'orders'
);
GRANT SELECT ON app.orders_ext TO 'report_reader'@'%';
SELECT * FROM app.orders_ext;
```

Re-register an older per-table definition by dropping its TiDB alias, creating
it with `catalog_name`, and granting access to the new alias. The remote table
and its files stay in place. Remove the former `iceberg.registered-catalog-uri`
and `iceberg.registered-catalog-token-file` settings from the TiDB configuration
before starting the new binary.

Dropping and recreating the Catalog, changing its URI, warehouse or data root,
or replacing the remote table with a different UUID requires re-registration.
Mapping changes and token-file rotation do not invalidate registrations.

## Connect a named REST Catalog

Configure the Catalog once in the TiDB configuration file and choose which remote namespaces to expose as MySQL schemas.

```toml
[iceberg.catalogs.reporting]
uri = "https://catalog.example.com"
warehouse = ""
data-root = "s3://example-warehouse/reporting"
token-file = "/run/secrets/reporting-catalog-token"

[iceberg.catalogs.reporting.namespaces]
lake_sales = ["sales"]
lake_finance = ["org", "finance"]
```

The namespace arrays use the Catalog's exact spelling. Use unique SQL aliases across Catalogs. A native TiDB schema takes precedence if it already has the same name. Configure the same mappings on all TiDB instances that serve the cluster. The optional token file uses HTTPS and is read for every Catalog connection, so atomically replacing it rotates the credential. Configure access to the S3 data root in the TiDB process's AWS environment or IAM role.

```sql
SHOW DATABASES LIKE 'lake_%';
SHOW TABLES FROM lake_sales;
GRANT SELECT ON lake_sales.orders TO 'report_reader'@'%';
GRANT SELECT ON app.customers TO 'report_reader'@'%';
SELECT c.region, COUNT(*)
FROM lake_sales.orders AS o
JOIN app.customers AS c ON c.id = o.customer_id
GROUP BY c.region;
```

`SHOW TABLES` discovers the current tables and filters the output by the caller's privileges. The mapping is read-only and table grants are bound to the remote table's identity. A remote drop and recreation requires a new grant. The original single-namespace configuration is also supported.

## Historical reads

```sql
SHOW SNAPSHOTS FROM sales.orders_ext;
SELECT * FROM sales.orders_ext FOR VERSION AS OF 2772380552246127692;
```

Both statements require SELECT on the external table. The list contains retained versions ordered by commit time, newest first. The columns are `version`, `committed_at` (UTC with millisecond precision), `operation`, and `is_current` (1 for the current snapshot). Copy the positive decimal `version` into the query with or without quotes. Historical reads use the snapshot's rows and its recorded schema. Older snapshots without a schema ID use the current table schema. An unknown or expired version returns an error. The clause applies to one table reference, and the usual Iceberg autocommit SELECT requirements still apply.

Use an existing Iceberg tag to select a named historical snapshot:

```sql
SELECT * FROM sales.orders_ext FOR VERSION AS OF 'nov_close';
SHOW ICEBERG FILES FROM sales.orders_ext FOR VERSION AS OF 'nov_close';
```

Tags are case-sensitive and resolved from the same Catalog response as the
statement's other references to that table. A tag pins the referenced
snapshot and its historical schema; a missing tag or snapshot is an error.
Quoted numeric values remain snapshot IDs. Branches (including `main`) are
not accepted as tags. TiDB does not create tags, select by timestamp, or
change the snapshot of any native TiKV table in the query.

## Inspect a snapshot's partitions and files

Use the snapshot ID shown in `EXPLAIN` to check which files were present in
that table version, without opening any data or row-delete file:

```sql
SHOW ICEBERG PARTITIONS FROM sales.orders_ext FOR VERSION AS OF 2772380552246127692;
SHOW ICEBERG FILES FROM sales.orders_ext FOR VERSION AS OF 2772380552246127692;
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

Use the Spark fixture generated above, Python 3, OpenSSL, a MySQL-compatible command-line client, and compatible TiDB, PD, and TiKV binaries. Put `tidb-server` built from this checkout, `pd-server`, and `tikv-server` in one directory.

```sh
python tests/iceberg/readonly_smoke.py --fixture-dir "$fixture_dir" --bin-dir /path/to/bin
```

The command starts an isolated loopback cluster and an HTTPS REST Catalog. It connects one named Catalog with two namespaces and discovers and queries Spark-written tables through the MySQL protocol. It exercises per-table grants and revocation and multi-table Iceberg and TiKV JOIN. It then publishes a snapshot with a position delete and atomically replaces the Catalog token file. The test checks the snapshot list before and after publication and compares both explicit versions with Spark. The same session executes the prepared statement again and checks that it sees the deletion and bypasses the plan cache. The command shuts down its servers and prints the temporary directory containing the logs.
