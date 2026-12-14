# Iceberg SQL regression

`fixture.py` uses Spark 3.5.6, Iceberg 1.10.0, and SQLite JDBC 3.46.1.3 to create Parquet tables and query specific snapshots. Each case records the original metadata file and Spark rows. The TiDB test serves that metadata through a local REST Catalog and compares the rows returned by a registered external table.

The comparison covers v1 reads, both v2 row delete encodings, equality deletes with the delete key omitted from the projection, schema and partition evolution, NULL, decimal, binary, dates, and both timestamp types. The SQL and Catalog tests also check statement-level snapshot consistency, new snapshots between prepared executions, SELECT grants and revocation, bearer credential rotation, caller deadlines, missing files, cancellation, and write rejection.

Run from the repository root with Java 17, Go from `go.mod`, and Python with `pyspark==3.5.6` installed. Place the Iceberg Spark 3.5 Scala 2.12 runtime and SQLite JDBC jars listed in the workflow in one directory.

```sh
fixture_dir=$(mktemp -d)
python tests/iceberg/fixture.py "$fixture_dir" --jars-dir /path/to/jars
TILAKE_ICEBERG_FIXTURE_DIR="$fixture_dir" go test -tags=intest -count=1 -v \
  -run '^(TestIceberg|TestCatalogReadOnlyOrigin)' ./pkg/icebergcatalog ./pkg/executor/test/showtest
```

Prepared SELECT resolves the current snapshot at each execution and bypasses the plan cache. Explicit transactions and locking reads return the autocommit SELECT error. The configured REST mapping exercises bearer rotation over local HTTPS. Explicitly registered tables in this suite use an anonymous Catalog, and object storage coverage uses a local S3-compatible HTTP fixture.
