# Iceberg SQL regression

For Catalog setup and SQL examples, see the [Iceberg guide](../../docs/iceberg.md).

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

## External scan contract

The SQL path is exercised with a separate in-memory reader that has no Iceberg
dependency. Its tests cover final SQL predicates, projection, mixed joins,
ordinary counts, early close, cancellation, errors, and grant isolation. The
dependency guard permits Iceberg-specific Catalog administration and inspection
at their compatibility entry points; shared planning and batch execution must
not import the SDK.

```sh
go run ./tests/iceberg/check_scan_boundary.go
go test -tags=intest -count=1 -run '^TestExternal' ./pkg/executor/test/showtest ./pkg/privilege
GOMAXPROCS=4 go test -tags=intest -run '^$' -bench '^BenchmarkTiLakeExternalBoundary$'   -benchtime=60x -count=5 ./pkg/executor/test/showtest
```

The benchmark uses loopback HMS and S3 fixtures, with 2-row and 32,768-row
external scans. It reports planning workload wall time and allocations, first
batch latency, drain throughput, Arrow peak, and request counts. Compare
identical fixtures, runtime settings, and hardware; these are not production
cluster measurements.

## UUID, fixed bytes, and nested values

See [UUID, fixed bytes, and nested values](../../docs/iceberg.md#uuid-fixed-bytes-and-nested-values) in the Iceberg guide.

## Metadata COUNT(*)

See [Metadata COUNT(*)](../../docs/iceberg.md#metadata-count) in the Iceberg guide.

## Date ranges and scan diagnostics

See [Date ranges and scan diagnostics](../../docs/iceberg.md#date-ranges-and-scan-diagnostics) in the Iceberg guide.

## Manage a REST Catalog with SQL

See [Manage a REST Catalog with SQL](../../docs/iceberg.md#manage-a-rest-catalog-with-sql) in the Iceberg guide.

## Connect to Hive Metastore

See [Connect to Hive Metastore](../../docs/iceberg.md#connect-to-hive-metastore) in the Iceberg guide.

## Historical reads

See [Historical reads](../../docs/iceberg.md#historical-reads) in the Iceberg guide.

## Inspect a snapshot's partitions and files

See [Inspect a snapshot's partitions and files](../../docs/iceberg.md#inspect-a-snapshots-partitions-and-files) in the Iceberg guide.

## End-to-end read-only smoke test

Generate the Spark fixture with the additional `--stage-smoke-s3` flag. The smoke test uses Python 3 with boto3, OpenSSL, a MySQL-compatible command-line client, and compatible RustFS, TiDB, PD, and TiKV binaries. Put `tidb-server` built from this checkout, `pd-server`, and `tikv-server` in one directory.

```sh
python tests/iceberg/readonly_smoke.py --fixture-dir "$fixture_dir" --bin-dir /path/to/bin --rustfs /path/to/rustfs
```

The command starts an isolated loopback cluster and an HTTPS REST Catalog. It connects two named Catalogs with same-named tables and queries Spark-written data through the MySQL protocol. It exercises per-table grants, revocation, Catalog isolation and JOINs across both Catalogs and TiKV. It then publishes a snapshot with a position delete and atomically replaces the Catalog token file. The test checks the snapshot list before and after publication and compares both explicit versions with Spark. The same session executes the prepared statement again and checks that it sees the deletion and bypasses the plan cache. The command shuts down its servers and prints the temporary directory containing the logs.

## Hash JOIN dynamic file pruning

See [eligibility and EXPLAIN counters](../../docs/iceberg.md#hash-join-dynamic-file-pruning) in the Iceberg guide.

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
