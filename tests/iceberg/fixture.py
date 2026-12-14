# Copyright 2026 PingCAP, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

import argparse
import json
import os
import sqlite3
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

args = argparse.ArgumentParser(description="Write Spark Iceberg tables and expected SQL rows for TiDB")
args.add_argument("run_dir", type=Path)
args.add_argument("--jars-dir", type=Path, required=True)
opts = args.parse_args()
root = opts.run_dir.resolve()
root.mkdir(parents=True, exist_ok=True)
if (root / "catalog.db").exists():
    raise SystemExit(f"Choose a fresh run directory: {root}")

os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
spark = (
    SparkSession.builder.master("local[2]").appName("TiDB Iceberg SQL parity")
    .config("spark.jars", ",".join(str(p) for p in sorted(opts.jars_dir.resolve().glob("*.jar"))))
    .config("spark.ui.enabled", "false")
    .config("spark.sql.shuffle.partitions", "1")
    .config("spark.sql.session.timeZone", "UTC")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.fixture", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.fixture.catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog")
    .config("spark.sql.catalog.fixture.uri", f"jdbc:sqlite:{root / 'catalog.db'}")
    .config("spark.sql.catalog.fixture.warehouse", (root / "warehouse").as_uri())
    .config("spark.sql.catalog.fixture.jdbc.schema-version", "V1")
    .config("spark.sql.catalog.fixture.cache-enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")


def select(table, columns, snapshot, predicate, time_zone):
    where = "" if predicate is None else f" WHERE {predicate[0]} = '{predicate[1]}'"
    query = f"SELECT {', '.join(columns)} FROM fixture.checks.{table} VERSION AS OF {snapshot}{where}"
    spark.conf.set("spark.sql.session.timeZone", time_zone)
    try:
        names = [f"c{index}" for index in range(len(columns))]
        results = spark.sql(query).toDF(*names).select(*(col(name).cast("string") for name in names))
        return sorted((list(row) for row in results.collect()), key=json.dumps)
    finally:
        spark.conf.set("spark.sql.session.timeZone", "UTC")


def latest(table):
    return spark.sql(
        f"SELECT snapshot_id FROM fixture.checks.{table}.snapshots "
        "ORDER BY committed_at DESC LIMIT 1"
    ).first().snapshot_id


def metadata_location(table):
    with sqlite3.connect(root / "catalog.db") as catalog:
        location, = catalog.execute(
            "SELECT metadata_location FROM iceberg_tables "
            "WHERE catalog_name = 'fixture' AND table_namespace = 'checks' AND table_name = ?",
            (table,),
        ).fetchone()
        return location


def create():
    spark.sql("CREATE NAMESPACE fixture.checks")
    cases = []

    def record(name, table, columns, expected, predicate=None, time_zone="+00:00"):
        snapshot = latest(table)
        expected = [[None if value is None else str(value) for value in row] for row in expected]
        rows = select(table, columns, snapshot, predicate, time_zone)
        assert rows == sorted(expected, key=json.dumps), name
        cases.append(dict(
            name=name,
            table=table,
            columns=columns,
            snapshot=snapshot,
            metadata_location=metadata_location(table),
            predicate=predicate,
            time_zone=time_zone,
            rows=rows,
        ))

    spark.sql("CREATE TABLE fixture.checks.v1 (id BIGINT, category STRING) USING iceberg "
              "TBLPROPERTIES ('format-version'='1')")
    spark.sql("INSERT INTO fixture.checks.v1 VALUES (1, 'red'), (2, NULL)")
    record("v1_pinned_before_append", "v1", ["id", "category"], [[1, "red"], [2, None]])
    spark.sql("INSERT INTO fixture.checks.v1 VALUES (3, 'blue')")
    record("v1_current", "v1", ["id", "category"], [[1, "red"], [2, None], [3, "blue"]])

    spark.sql("CREATE TABLE fixture.checks.v2_pos (id BIGINT, category STRING) USING iceberg "
              "PARTITIONED BY (category) TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')")
    spark.sql("INSERT INTO fixture.checks.v2_pos VALUES (1, 'red'), (2, 'red'), (3, 'blue'), (4, 'blue')")
    record("v2_pinned_before_delete", "v2_pos", ["id", "category"],
           [[1, "red"], [2, "red"], [3, "blue"], [4, "blue"]])
    spark.sql("DELETE FROM fixture.checks.v2_pos WHERE id = 2")
    assert [r.content for r in spark.sql("SELECT DISTINCT content FROM fixture.checks.v2_pos.delete_files").collect()] == [1]
    record("v2_position_delete", "v2_pos", ["id", "category"], [[1, "red"], [3, "blue"], [4, "blue"]])

    spark.sql("ALTER TABLE fixture.checks.v2_pos REPLACE PARTITION FIELD category WITH truncate(1, category)")
    spark.sql("ALTER TABLE fixture.checks.v2_pos RENAME COLUMN category TO label")
    spark.sql("INSERT INTO fixture.checks.v2_pos VALUES (5, 'green'), (6, NULL)")
    assert spark.sql("SELECT DISTINCT spec_id FROM fixture.checks.v2_pos.data_files").count() == 2
    record("v2_evolved_schema_and_partition", "v2_pos", ["id", "label"],
           [[1, "red"], [3, "blue"], [4, "blue"], [5, "green"], [6, None]])
    record("v2_evolved_predicate", "v2_pos", ["id", "label"], [[3, "blue"], [4, "blue"]], ["label", "blue"])
    spark.sql("ALTER TABLE fixture.checks.v2_pos ADD COLUMN new_id BIGINT")
    spark.sql("INSERT INTO fixture.checks.v2_pos VALUES (7, 'yellow', 700)")
    record("v2_added_column", "v2_pos", ["id", "new_id"],
           [[1, None], [3, None], [4, None], [5, None], [6, None], [7, 700]])

    spark.sql("CREATE TABLE fixture.checks.v2_eq (id INT, category STRING) USING iceberg "
              "TBLPROPERTIES ('format-version'='2')")
    spark.sql("INSERT INTO fixture.checks.v2_eq VALUES (11, 'keep'), (12, 'drop'), (13, NULL)")
    write_equality_delete()
    assert [r.content for r in spark.sql("SELECT DISTINCT content FROM fixture.checks.v2_eq.delete_files").collect()] == [2]
    record("v2_equality_delete", "v2_eq", ["id", "category"], [[11, "keep"], [13, None]])
    record("v2_equality_projection_without_key", "v2_eq", ["category"], [["keep"], [None]])

    spark.sql("""
        CREATE TABLE fixture.checks.types (
          id INT, price DECIMAL(12,3), day DATE, wall_time TIMESTAMP_NTZ, instant TIMESTAMP, payload BINARY
        ) USING iceberg TBLPROPERTIES ('format-version'='2')
    """)
    spark.sql("""
        INSERT INTO fixture.checks.types VALUES
          (1, 123456789.120, DATE '2024-07-01',
           TIMESTAMP_NTZ '2024-07-01 12:34:56.123456', TIMESTAMP '2024-07-01 12:34:56.123456-07:00', X'00FA'),
          (2, -0.001, DATE '1969-12-31', NULL, NULL, NULL)
    """)
    columns = ["id", "price", "day", "wall_time", "instant", "hex(payload)"]
    record("v2_types_utc", "types", columns,
           [[1, "123456789.120", "2024-07-01", "2024-07-01 12:34:56.123456",
             "2024-07-01 19:34:56.123456", "00FA"], [2, "-0.001", "1969-12-31", None, None, None]])
    record("v2_types_session_zone", "types", columns,
           [[1, "123456789.120", "2024-07-01", "2024-07-01 12:34:56.123456",
             "2024-07-02 03:34:56.123456", "00FA"], [2, "-0.001", "1969-12-31", None, None, None]], time_zone="+08:00")

    (root / "cases.json").write_text(json.dumps(cases, indent=2) + "\n")


def write_equality_delete():
    jvm = spark.sparkContext._jvm
    java_iceberg = jvm.org.apache.iceberg
    table = java_iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, "fixture.checks.v2_eq")
    key_field = table.schema().findField("id")
    key_schema = java_iceberg.Schema(jvm.java.util.Collections.singletonList(key_field))
    equality_ids = spark.sparkContext._gateway.new_array(jvm.int, 1)
    equality_ids[0] = key_field.fieldId()
    writer_factory = java_iceberg.data.GenericAppenderFactory(
        table.schema(), table.spec(), equality_ids, key_schema, None
    )
    output_file = table.io().newOutputFile(table.location() + "/data/equality-delete.parquet")
    output = java_iceberg.encryption.EncryptedFiles.plainAsEncryptedOutput(output_file)
    writer = writer_factory.newEqDeleteWriter(output, java_iceberg.FileFormat.PARQUET, None)
    try:
        key = java_iceberg.data.GenericRecord.create(key_schema)
        key.setField("id", 12)
        writer.write(key)
    finally:
        writer.close()
    table.newRowDelta().addDeletes(writer.toDeleteFile()).commit()


try:
    create()
finally:
    spark.stop()
