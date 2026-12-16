"""Build Spark reference snapshots that vary manifest volume and selectivity."""

from argparse import ArgumentParser
import csv
import json
import sqlite3
from pathlib import Path
from urllib.parse import unquote, urlsplit

from pyspark.sql import SparkSession

parser = ArgumentParser(description=__doc__)
parser.add_argument("--output", type=Path, required=True)
parser.add_argument("--jars-dir", type=Path, required=True)
args = parser.parse_args()
directory = args.output.resolve()
directory.mkdir()
jars = sorted(args.jars_dir.glob("*.jar"))
spark = (
    SparkSession.builder.master("local[4]")
    .appName("TiLake large Iceberg estimator reference")
    .config("spark.jars", ",".join(str(jar.resolve()) for jar in jars))
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.prepare", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.prepare.catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog")
    .config("spark.sql.catalog.prepare.uri", f"jdbc:sqlite:{directory / 'catalog.db'}")
    .config("spark.sql.catalog.prepare.jdbc.schema-version", "V1")
    .config("spark.sql.catalog.prepare.warehouse", (directory / "warehouse").as_uri().replace("file:///", "file:/", 1))
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.shuffle.partitions", "64")
    .config("spark.sql.adaptive.enabled", "false")
    .config("spark.ui.enabled", "false")
    .config("spark.ui.showConsoleProgress", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")
table = "prepare.bench.orders"
snapshots = []


def take_snapshot(label, files):
    with sqlite3.connect(directory / "catalog.db") as connection:
        location, = connection.execute(
            "SELECT metadata_location FROM iceberg_tables WHERE table_name = 'orders'"
        ).fetchone()
    data = json.loads(Path(unquote(urlsplit(location).path)).read_text())
    snapshot_id = data["current-snapshot-id"]
    current = next(item for item in data["snapshots"] if item["snapshot-id"] == snapshot_id)
    summary = current["summary"]
    assert int(summary["total-data-files"]) == files, (label, summary)
    spark.read.option("snapshot-id", str(snapshot_id)).table(table).createOrReplaceTempView("facts")
    expected = {}
    for condition in ("p = 1", "p = 2", "p >= 1", "p = 3"):
        expected[condition] = list(spark.sql(f"SELECT COUNT(id), SUM(id) FROM facts WHERE {condition}").first())
    snapshots.append(dict(label=label, snapshot=snapshot_id, files=files, summary=summary, expected=expected))
    print(label, files, expected["p = 1"], flush=True)
    return data


def append_background(start, end):
    spark.sql(
        f"INSERT INTO {table} SELECT id + 10000, 2, CAST(id AS INT), id % 1024, id % 4 "
        f"FROM range({start}, {end})"
    )


try:
    spark.sql("CREATE NAMESPACE prepare.bench")
    spark.sql(
        f"CREATE TABLE {table} (id BIGINT, p INT, shard INT, customer_id BIGINT, store_id BIGINT) "
        "USING iceberg PARTITIONED BY (p, shard) "
        "TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read', 'commit.manifest-merge.enabled'='false', 'write.spark.fanout.enabled'='false', 'write.parquet.row-group-size-bytes'='131072', 'write.parquet.page-size-bytes'='16384')"
    )
    spark.sql(f"INSERT INTO {table} SELECT id, 1, CAST(id % 4 AS INT), id % 1024, id % 4 FROM range(65536)")
    append_background(0, 508)
    take_snapshot("512", 512)
    append_background(508, 509)
    take_snapshot("513", 513)
    spark.sql(f"ALTER TABLE {table} ADD PARTITION FIELD bucket(8, id)")
    append_background(509, 3068)
    take_snapshot("3072-evolved", 3072)
    spark.sql(f"DELETE FROM {table} WHERE p = 1 AND id = 0")
    metadata = take_snapshot("3072-position-delete", 3072)
    assert int(snapshots[-1]["summary"]["total-delete-files"]) == 1
    spark.sql("CREATE TEMP VIEW customers AS SELECT id, id % 997 AS segment FROM range(1024)")
    spark.sql("CREATE TEMP VIEW stores AS SELECT id, id AS market FROM range(4)")
    spark.sql("CREATE TEMP VIEW bands AS SELECT id, id % 2 AS active FROM range(997)")
    reports = {}
    for name, where in {
        "four_sparse": "b.id=5 AND s.market=1 AND o.p=1",
        "four_dense_in_partition": "b.active=1 AND o.p=1",
    }.items():
        sql = (
            "SELECT COUNT(o.id), SUM(o.id) FROM facts o "
            "JOIN customers c ON o.customer_id=c.id "
            "JOIN stores s ON o.store_id=s.id "
            "JOIN bands b ON c.segment=b.id "
            f"WHERE {where}"
        )
        reports[name] = dict(where=where, expected=list(spark.sql(sql).first()))

    target = "s3://tilake-bench/warehouse/orders"
    stage = (directory / "stage").as_uri().replace("file:///", "file:/", 1)
    copied = spark.sql(
        f"CALL prepare.system.rewrite_table_path(table => 'bench.orders', source_prefix => '{metadata['location']}', "
        f"target_prefix => '{target}', staging_location => '{stage}')"
    ).first()
    copy_plan = Path(unquote(urlsplit(copied.file_list_location).path))
    source = [copy_plan] if copy_plan.is_file() else sorted(copy_plan.glob("*.csv"))
    mapping = []
    for path in source:
        with path.open() as stream:
            mapping.extend(csv.reader(stream))
    fixture = dict(
        snapshot=snapshots[-1]["snapshot"], snapshots=snapshots, reports=reports,
        metadata=f"{target}/metadata/{copied.latest_version}", mapping=mapping,
    )
    (directory / "fixture.json").write_text(json.dumps(fixture, indent=2) + "\n")
finally:
    spark.stop()
