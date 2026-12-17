# TiLake

TiLake extends [TiDB](https://github.com/pingcap/tidb) with read-only Apache Iceberg access. Use a MySQL client to query Iceberg tables and join them with native TiKV tables in the same SQL statement.

- Connect an HTTPS Iceberg REST Catalog or a Hive Metastore over Thrift.
- Read Iceberg v1/v2 Parquet tables on S3-compatible storage, including v2 position and equality deletes.
- Query the current snapshot or a retained version by snapshot ID, tag, or timestamp.

Iceberg SELECT runs in autocommit mode. External tables are read-only.

## Build and connect

Use the Go version in [go.mod](go.mod) and an existing PD/TiKV cluster.

```sh
mkdir -p bin
go build -mod=readonly -o bin/tidb-server ./cmd/tidb-server
./bin/tidb-server --store=tikv --path=pd.example.com:2379 --host=127.0.0.1
mysql --host=127.0.0.1 --port=4000 --user=root
```

Configure the TiDB Server process with read access to the S3 prefix. This example uses a Hive Metastore without SASL in which `sales.orders` is already registered as an Iceberg table. The SQL user needs `ICEBERG_CATALOG_ADMIN` or `SUPER` to create the Catalog.

```sql
CREATE CATALOG hive_lake USING ICEBERG OPTIONS (
  URI = 'thrift://metastore.example.com:9083',
  DATA_ROOT = 's3://example-warehouse/sales/'
);
SHOW TABLES IN hive_lake.sales;
SELECT * FROM hive_lake.sales.orders LIMIT 10;
```

The [Iceberg guide](docs/iceberg.md) covers REST and HMS connections, grants, snapshots, and a TiKV JOIN example.

## Development

- [Contributing](CONTRIBUTING.md) and [development rules](AGENTS.md)
- [Iceberg SQL regression and live smoke tests](tests/iceberg/README.md)
- [Iceberg regression on GitHub Actions](https://github.com/elioyu-07/tidb4iceberg/actions/workflows/iceberg-regression.yml)
- [Report an issue](https://github.com/elioyu-07/tidb4iceberg/issues)

TiLake includes work from the [TiDB contributors](CONTRIBUTORS.md) and is available under the [Apache 2.0 license](LICENSE).
