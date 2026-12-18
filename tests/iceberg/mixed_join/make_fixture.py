"""Write the mixed JOIN fixture and calculate expected rows in Spark."""

import argparse
import csv
import json
import sqlite3
from pathlib import Path
from urllib.parse import unquote, urlsplit

from pyspark.sql import SparkSession

from workload import CUSTOMERS, DAYS, REPORTS, STORES, report_sql


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--jars-dir", required=True, type=Path)
    parser.add_argument("--rows-per-day", type=int, default=62_500)
    parser.add_argument("--uneven-file-sizes", action="store_true",
                        help="Write the first two days without store partitioning, then evolve the spec")
    args = parser.parse_args()
    if args.rows_per_day < STORES:
        parser.error(f"--rows-per-day must be at least {STORES}")
    root = args.output.resolve()
    root.mkdir(parents=True)
    jars = sorted(args.jars_dir.glob("*.jar"))
    if not jars:
        parser.error("--jars-dir must hold the Spark Iceberg runtime and SQLite JDBC jars")
    spark = (
        SparkSession.builder.master("local[4]")
        .appName("TiLake mixed JOIN reference")
        .config("spark.jars", ",".join(str(jar.resolve()) for jar in jars))
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config("spark.sql.catalog.prepare", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.prepare.catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog")
        .config("spark.sql.catalog.prepare.uri", f"jdbc:sqlite:{root / 'catalog.db'}")
        .config("spark.sql.catalog.prepare.jdbc.schema-version", "V1")
        .config("spark.sql.catalog.prepare.warehouse", (root / "warehouse").as_uri().replace("file:///", "file:/", 1))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "32")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    rows = DAYS * args.rows_per_day
    try:
        spark.sql("CREATE NAMESPACE prepare.bench")
        parts = "days(order_date)" if args.uneven_file_sizes else "days(order_date), store_id"
        spark.sql(
            "CREATE TABLE prepare.bench.orders "
            "(id BIGINT, customer_id BIGINT, store_id BIGINT, order_date DATE, payload STRING) "
            f"USING iceberg PARTITIONED BY ({parts}) "
            "TBLPROPERTIES ('format-version'='2')"
        )

        def insert_rows(lo, hi):
            spark.sql(
                "INSERT INTO prepare.bench.orders "
                f"SELECT id, id % {CUSTOMERS}, id % {STORES}, "
                f"date_add(DATE '2026-01-01', CAST(id DIV {args.rows_per_day} AS INT)), "
                f"sha2(CAST(id AS STRING), 256) FROM range({lo}, {hi})"
            )

        if args.uneven_file_sizes:
            cut = 2 * args.rows_per_day
            insert_rows(0, cut)
            spark.sql("ALTER TABLE prepare.bench.orders ADD PARTITION FIELD store_id")
            insert_rows(cut, rows)
        else:
            insert_rows(0, rows)
        with sqlite3.connect(root / "catalog.db") as catalog:
            location, = catalog.execute(
                "SELECT metadata_location FROM iceberg_tables WHERE table_name = 'orders'"
            ).fetchone()
        metadata = json.loads(Path(unquote(urlsplit(location).path)).read_text())
        snapshot = metadata["current-snapshot-id"]
        spark.read.option("snapshot-id", str(snapshot)).table(
            "prepare.bench.orders"
        ).createOrReplaceTempView("bench_orders")
        spark.sql(
            f"CREATE TEMP VIEW bench_customers AS SELECT id, id % 997 AS segment FROM range({CUSTOMERS})"
        )
        spark.sql(f"CREATE TEMP VIEW bench_stores AS SELECT id, id AS market FROM range({STORES})")
        expected = {
            name: list(spark.sql(
                report_sql(name, "bench_orders", "bench_customers", "bench_stores")
            ).first())
            for name in REPORTS
        }
        if expected["two_full"][0] != rows or expected["three_full"] != expected["two_full"]:
            raise AssertionError("unexpected Spark full JOIN result")

        target = "s3://tilake-bench/warehouse/orders"
        stage = (root / "stage").as_uri().replace("file:///", "file:/", 1)
        copied = spark.sql(
            "CALL prepare.system.rewrite_table_path("
            f"table => 'bench.orders', source_prefix => '{metadata['location']}', "
            f"target_prefix => '{target}', staging_location => '{stage}')"
        ).first()
        copy_plan = Path(unquote(urlsplit(copied.file_list_location).path))
        files = [copy_plan] if copy_plan.is_file() else sorted(copy_plan.glob("*.csv"))
        mapping = []
        for file in files:
            with file.open() as stream:
                mapping.extend(csv.reader(stream))
        if not mapping:
            raise RuntimeError("Spark produced an empty S3 copy plan")
        fixture = dict(
            snapshot=snapshot, rows=rows,
            files=spark.sql("SELECT COUNT(*) FROM prepare.bench.orders.files").first()[0],
            metadata=f"{target}/metadata/{copied.latest_version}", mapping=mapping, expected=expected,
            spark_version=spark.version,
        )
        (root / "fixture.json").write_text(json.dumps(fixture, indent=2) + "\n")
        print(f"Spark {spark.version} wrote {rows:,} rows in {fixture['files']} files at snapshot {snapshot}.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
