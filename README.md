# TiLake

TiLake extends [TiDB](https://github.com/pingcap/tidb) with read-only access to [Apache Iceberg](https://iceberg.apache.org/).
Use a MySQL client to join live TiDB tables with Iceberg data in one SQL query.
TiDB reads Parquet files directly from S3-compatible storage without first
importing them into TiKV.

[Try a local join](#try-a-local-join) · [Build and connect](#build-and-connect) ·
[Iceberg guide](docs/iceberg.md) · [Historical reads](docs/iceberg.md#historical-reads)

## Count orders for each store in Shanghai

A retailer keeps its store directory in the TiDB table `app.stores` and its
order history in the Iceberg table `sales_lake.sales.orders`. The three-part
name identifies the catalog (`sales_lake`), namespace (`sales`), and table (`orders`).

```sql
SELECT s.id, COUNT(*) AS orders
FROM sales_lake.sales.orders AS o
JOIN app.stores AS s ON s.id = o.store_id
WHERE s.city = 'Shanghai'
GROUP BY s.id
ORDER BY s.id;
```

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/tilake-query-dark.svg">
  <img src="docs/images/tilake-query.svg" width="100%" alt="TiDB joins Shanghai stores from TiKV with Iceberg orders on S3. Runtime filtering reduces the scan from 140 rows to 36. Store 101 has 24 orders and store 205 has 12.">
</picture>

In this local example, each store has one Parquet file. TiDB builds a hash
table from the two Shanghai stores and uses their IDs to open **2 of 8 files**.
The query returns the same counts with runtime filtering on or off.

The files TiDB can skip depend on the join plan and file layout. To see what
happens on your data, prefix the query with [`EXPLAIN ANALYZE`](docs/iceberg.md#hash-join-dynamic-file-pruning)
and inspect `runtime_pruning` and `data_files_opened`.

## Try a local join

Run this SQL test from the repository root using the Go version in [go.mod](go.mod).
It joins a native table with sample Parquet data using a temporary catalog.
No external cluster is required.

```sh
go test -mod=readonly -tags=intest -count=1 \
  -run '^TestIcebergStreamingSQL$' ./pkg/executor/test/showtest
```

## Build and connect

Build the `tilake` branch of this repository. Replace the PD address with
the endpoint for your existing PD/TiKV cluster.

```sh
mkdir -p bin
go build -mod=readonly -o bin/tidb-server ./cmd/tidb-server
./bin/tidb-server --store=tikv --path=pd.example.com:2379 --host=127.0.0.1
```

In another terminal, connect with a MySQL client.

```sh
mysql --host=127.0.0.1 --port=4000 --user=root
```

Give the TiDB server process read access to the S3 prefix. A SQL administrator
with `ICEBERG_CATALOG_ADMIN` or `SUPER` can register an
[HTTPS REST catalog](docs/iceberg.md#manage-a-rest-catalog-with-sql) or a
[Hive Metastore](docs/iceberg.md#connect-to-hive-metastore).

This example assumes an existing Iceberg table `sales.orders` in a Hive
Metastore without SASL. Replace the URI and data root with your own values.

```sql
CREATE CATALOG sales_lake USING ICEBERG OPTIONS (
  URI = 'thrift://metastore.example.com:9083',
  DATA_ROOT = 's3://example-warehouse/sales/'
);
SHOW TABLES IN sales_lake.sales;
SELECT * FROM sales_lake.sales.orders LIMIT 10;
```

To run the join above, you also need `app.stores` with `id` and `city`
columns, a matching `store_id` in the orders table, and `SELECT` on both tables.

## Supported reads

- Query Iceberg v1 and v2 tables in Parquet format, including v2 position and equality deletes.
- Read the current snapshot or select a [retained snapshot](docs/iceberg.md#historical-reads) by ID, tag, or timestamp.
- Run Iceberg `SELECT` statements in autocommit mode. Explicit transactions, locking reads, and Iceberg writes are unsupported.

## Development

- [Contributing](CONTRIBUTING.md) and [development rules](AGENTS.md)
- [Iceberg SQL regression and live smoke tests](tests/iceberg/README.md)
- [Mixed JOIN benchmarks](tests/iceberg/mixed_join/README.md)
- [Iceberg regression on GitHub Actions](https://github.com/elioyu-07/tidb4iceberg/actions/workflows/iceberg-regression.yml)
- [Report an issue](https://github.com/elioyu-07/tidb4iceberg/issues)

TiLake includes work from the [TiDB contributors](CONTRIBUTORS.md) and is
available under the [Apache 2.0 license](LICENSE).
