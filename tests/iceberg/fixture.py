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
import csv
from datetime import datetime, timezone
from itertools import islice
import json
import os
import sqlite3
from pathlib import Path
from urllib.parse import unquote, urlsplit

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

args = argparse.ArgumentParser(description="Write Spark Iceberg tables and expected SQL rows for TiDB")
args.add_argument("run_dir", type=Path)
args.add_argument("--jars-dir", type=Path, required=True)
args.add_argument("--stage-smoke-s3", action="store_true", help="also write the S3 copy plan for the live smoke test")
opts = args.parse_args()
root = opts.run_dir.resolve()
root.mkdir(parents=True, exist_ok=True)
if (root / "catalog.db").exists():
    raise SystemExit(f"Choose a fresh run directory: {root}")

os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
warehouse_uri = (root / "warehouse").as_uri()
if opts.stage_smoke_s3:
    warehouse_uri = warehouse_uri.replace("file:///", "file:/", 1)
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
    .config("spark.sql.catalog.fixture.warehouse", warehouse_uri)
    .config("spark.sql.catalog.fixture.jdbc.schema-version", "V1")
    .config("spark.sql.catalog.fixture.cache-enabled", "false")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")


def select(table, columns, snapshot, predicate, time_zone, where):
    if predicate is not None:
        where = f"{predicate[0]} = '{predicate[1]}'"
    where = f" WHERE {where}" if where else ""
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


def create_timestamp_history():
    table = "timestamp_orders"
    qualified = f"fixture.checks.{table}"

    def metadata():
        location = metadata_location(table)
        return location, json.loads(Path(unquote(urlsplit(location).path)).read_text())

    def utc_literal(millis):
        seconds, fraction = divmod(millis, 1000)
        return datetime.fromtimestamp(seconds, timezone.utc).strftime("%Y-%m-%d %H:%M:%S") + f".{fraction:03d}"

    spark.sql(f"CREATE TABLE {qualified} (id BIGINT, label STRING) USING iceberg")
    spark.sql(f"INSERT INTO {qualified} VALUES (1, 'first')")
    _, first = metadata()
    first_id = first["current-snapshot-id"]
    first_ms = first["snapshot-log"][-1]["timestamp-ms"]

    spark.sql(f"ALTER TABLE {qualified} RENAME COLUMN label TO status")
    spark.sql(f"INSERT INTO {qualified} VALUES (2, 'second')")
    _, second = metadata()
    second_id = second["current-snapshot-id"]
    second_ms = second["snapshot-log"][-1]["timestamp-ms"]

    spark.sql(f"CALL fixture.system.rollback_to_snapshot('checks.{table}', {first_id})").collect()
    rollback_location, rollback = metadata()
    rollback_ms = rollback["snapshot-log"][-1]["timestamp-ms"]
    assert rollback["current-snapshot-id"] == first_id
    assert first_ms < second_ms < rollback_ms

    cases = []
    for name, millis, column, snapshot, expected in (
        ("first_commit", first_ms, "label", first_id, ["1 first"]),
        ("before_second_commit", second_ms - 1, "label", first_id, ["1 first"]),
        ("second_commit", second_ms, "status", second_id, ["1 first", "2 second"]),
        ("before_rollback", rollback_ms - 1, "status", second_id, ["1 first", "2 second"]),
        ("rollback", rollback_ms, "label", first_id, ["1 first"]),
    ):
        rows = spark.sql(
            f"SELECT id, {column} FROM {qualified} TIMESTAMP AS OF '{utc_literal(millis)}' ORDER BY id"
        ).collect()
        rows = [f"{row.id} {row[column]}" for row in rows]
        assert rows == expected, name
        cases.append(dict(name=name, millis=millis, column=column, snapshot=snapshot, rows=rows))

    # Use the rollback metadata to exercise commits whose history entries have
    # the same millisecond. Spark's Iceberg implementation uses the last entry.
    tie = Path(unquote(urlsplit(rollback_location).path)).with_name("timestamp-tie.metadata.json")
    rollback["snapshot-log"][-1]["timestamp-ms"] = second_ms
    tie.write_text(json.dumps(rollback))

    jvm = spark.sparkContext._jvm
    iceberg_table = jvm.org.apache.iceberg.spark.Spark3Util.loadIcebergTable(spark._jsparkSession, qualified)
    # Keep the old data files because the pre-expiration fixture still reads them.
    iceberg_table.expireSnapshots().expireSnapshotId(second_id).cleanExpiredFiles(False).commit()
    expired_location, expired = metadata()
    assert all(entry["snapshot-id"] != second_id for entry in expired["snapshot-log"])
    assert all(snapshot["snapshot-id"] != second_id for snapshot in expired["snapshots"])

    (root / "timestamp-history.json").write_text(json.dumps(dict(
        metadata_location=rollback_location,
        expired_location=expired_location,
        tie_location=tie.as_uri(),
        cases=cases,
    ), indent=2) + "\n")


def create():
    spark.sql("CREATE NAMESPACE fixture.checks")
    cases = []
    runtime_cases = []

    def record(name, table, columns, expected, predicate=None, time_zone="+00:00",
               *, where="", planned_files=None, compare_row_group_io=False,
               metadata_count=None, split_count=False, reference_where=None):
        snapshot = latest(table)
        expected = [[None if value is None else str(value) for value in row] for row in expected]
        rows = select(table, columns, snapshot, predicate, time_zone, reference_where or where)
        assert rows == sorted(expected, key=json.dumps), name
        cases.append(dict(
            name=name,
            table=table,
            columns=columns,
            snapshot=snapshot,
            metadata_location=metadata_location(table),
            predicate=predicate,
            where=where,
            planned_files=planned_files,
            compare_row_group_io=compare_row_group_io,
            metadata_count=metadata_count,
            split_count=split_count,
            time_zone=time_zone,
            rows=rows,
        ))

    spark.sql("CREATE TABLE fixture.checks.v1 (id BIGINT, category STRING) USING iceberg "
              "TBLPROPERTIES ('format-version'='1')")
    spark.sql("INSERT INTO fixture.checks.v1 VALUES (1, 'red'), (2, NULL)")
    record("v1_pinned_before_append", "v1", ["id", "category"], [[1, "red"], [2, None]])
    record("count_v1_pinned", "v1", ["COUNT(*)"], [[2]], metadata_count=True)
    spark.sql("INSERT INTO fixture.checks.v1 VALUES (3, 'blue')")
    record("v1_current", "v1", ["id", "category"], [[1, "red"], [2, None], [3, "blue"]])
    record("count_v1_current", "v1", ["COUNT(*)"], [[3]], metadata_count=True)
    record("count_nullable_column", "v1", ["COUNT(category)"], [[2]], metadata_count=False)

    spark.sql("CREATE TABLE fixture.checks.v2_pos (id BIGINT, category STRING) USING iceberg "
              "PARTITIONED BY (category) TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')")
    spark.sql("INSERT INTO fixture.checks.v2_pos VALUES (1, 'red'), (2, 'red'), (3, 'blue'), (4, 'blue')")
    record("v2_pinned_before_delete", "v2_pos", ["id", "category"],
           [[1, "red"], [2, "red"], [3, "blue"], [4, "blue"]])
    spark.sql("ALTER TABLE fixture.checks.v2_pos CREATE TAG nov_close")
    spark.sql("DELETE FROM fixture.checks.v2_pos WHERE id = 2")
    assert [r.content for r in spark.sql("SELECT DISTINCT content FROM fixture.checks.v2_pos.delete_files").collect()] == [1]
    record("v2_position_delete", "v2_pos", ["id", "category"], [[1, "red"], [3, "blue"], [4, "blue"]])
    record("count_with_position_delete", "v2_pos", ["COUNT(*)"], [[3]], metadata_count=False)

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
              "PARTITIONED BY (truncate(10,id)) TBLPROPERTIES ('format-version'='2')")
    spark.sql("INSERT INTO fixture.checks.v2_eq VALUES (11, 'keep'), (12, 'drop'), (13, NULL)")
    write_equality_delete()
    assert [r.content for r in spark.sql("SELECT DISTINCT content FROM fixture.checks.v2_eq.delete_files").collect()] == [2]
    record("v2_equality_delete", "v2_eq", ["id", "category"], [[11, "keep"], [13, None]])
    record("count_with_equality_delete", "v2_eq", ["COUNT(*)"], [[2]], metadata_count=False)
    record("v2_equality_projection_without_key", "v2_eq", ["category"], [["keep"], [None]])
    spark.sql("INSERT INTO fixture.checks.v2_eq VALUES (31,'other')")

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

    window = "order_date >= DATE '2026-12-08' AND DATE '2026-12-15' > order_date"
    spark.sql("CREATE TABLE fixture.checks.date_parts (id BIGINT, order_date DATE) USING iceberg "
              "PARTITIONED BY (days(order_date)) "
              "TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')")
    spark.sql("INSERT INTO fixture.checks.date_parts VALUES "
              "(1, DATE '2026-12-08'), (2, DATE '2026-12-08'), (3, DATE '2026-12-01'), (4, NULL)")
    record("day_range_before_delete", "date_parts", ["id"], [[1], [2]], where=window, planned_files=1)
    record("count_entire_day", "date_parts", ["COUNT(*)"], [[2]], where=window, metadata_count=True)
    record("count_with_row_predicate", "date_parts", ["COUNT(*)"], [[1]],
           where=window + " AND id < 2", metadata_count=False)
    record("count_empty_partition_range", "date_parts", ["COUNT(*)"], [[0]],
           where="order_date >= DATE '2027-01-01'", metadata_count=True)
    spark.sql("DELETE FROM fixture.checks.date_parts WHERE id = 2")
    spark.sql("ALTER TABLE fixture.checks.date_parts REPLACE PARTITION FIELD days(order_date) "
              "WITH months(order_date)")
    spark.sql("INSERT INTO fixture.checks.date_parts VALUES "
              "(5, DATE '2026-12-14'), (6, DATE '2026-12-15'), (7, DATE '2026-11-30')")
    record("day_and_month_range_after_delete", "date_parts", ["id"], [[1], [5]],
           where=window, planned_files=2)
    record("count_month_partially_matches", "date_parts", ["COUNT(*)"], [[1]],
           where="order_date >= DATE '2026-12-14' AND order_date < DATE '2026-12-15'",
           metadata_count=False)
    record("count_partition_evolution", "date_parts", ["COUNT(*)"], [[2]],
           where="order_date >= DATE '2026-11-01' AND order_date < DATE '2026-12-05'",
           planned_files=2, metadata_count=True)
    spark.sql("ALTER TABLE fixture.checks.date_parts REPLACE PARTITION FIELD months(order_date) "
              "WITH years(order_date)")
    spark.sql("ALTER TABLE fixture.checks.date_parts SET TBLPROPERTIES ('write.metadata.metrics.default'='none')")
    spark.sql("INSERT INTO fixture.checks.date_parts VALUES "
              "(8, DATE '2025-12-10'), (9, DATE '2026-12-10'), (10, DATE '2026-12-20'), (11, DATE '2027-01-01')")
    assert spark.sql("SELECT DISTINCT spec_id FROM fixture.checks.date_parts.data_files").count() == 3
    record("year_range_after_partition_evolution", "date_parts", ["id"], [[1], [5], [9]],
           where=window, planned_files=3)

    spark.sql("CREATE TABLE fixture.checks.bucket_parts (id BIGINT, customer_id INT) USING iceberg "
              "PARTITIONED BY (bucket(8, customer_id)) "
              "TBLPROPERTIES ('format-version'='2', 'write.metadata.metrics.default'='none')")
    # 5 and 8 share an eight-way bucket, but separate after switching to 16.
    spark.sql("INSERT INTO fixture.checks.bucket_parts VALUES (1, 8), (2, 5), (3, 3)")
    spark.sql("ALTER TABLE fixture.checks.bucket_parts REPLACE PARTITION FIELD bucket(8, customer_id) "
              "WITH bucket(16, customer_id)")
    spark.sql("INSERT INTO fixture.checks.bucket_parts VALUES (4, 8), (5, 5)")
    assert spark.sql("SELECT COUNT(*) FROM fixture.checks.bucket_parts.data_files").first()[0] == 4
    record("bucket_equality_after_partition_evolution", "bucket_parts", ["id"], [[1], [4]],
           where="customer_id = 8", planned_files=2)

    spark.sql("CREATE TABLE fixture.checks.truncate_parts (id BIGINT, amount INT) USING iceberg "
              "PARTITIONED BY (truncate(10, amount)) "
              "TBLPROPERTIES ('format-version'='2', 'write.metadata.metrics.default'='none')")
    spark.sql("INSERT INTO fixture.checks.truncate_parts VALUES "
              "(1, -21), (2, -10), (3, -1), (4, 0), (5, 4), (6, 9), (7, 10)")
    spark.sql("ALTER TABLE fixture.checks.truncate_parts REPLACE PARTITION FIELD truncate(10, amount) "
              "WITH truncate(4, amount)")
    spark.sql("INSERT INTO fixture.checks.truncate_parts VALUES (8, -1), (9, -4), (10, 1), (11, 10)")
    assert spark.sql("SELECT COUNT(*) FROM fixture.checks.truncate_parts.data_files").first()[0] == 7
    record("truncate_range_after_partition_evolution", "truncate_parts", ["id"], [[3], [4], [5], [8], [10]],
           where="-1 <= amount AND amount < 5", planned_files=4)
    record("truncate_exclusive_negative_boundary", "truncate_parts", ["id"], [[1]],
           where="amount < -10", planned_files=1)

    spark.sql("CREATE TABLE fixture.checks.truncate_limits (id BIGINT, amount BIGINT) USING iceberg "
              "PARTITIONED BY (truncate(10, amount)) "
              "TBLPROPERTIES ('format-version'='2', 'write.metadata.metrics.default'='none')")
    spark.sql("INSERT INTO fixture.checks.truncate_limits VALUES "
              "(1, -9223372036854775808), (2, -9223372036854775807), (3, -9223372036854775801), "
              "(4, -9223372036854775800), (5, 0), (6, 10)")
    # Evaluate Spark's reference predicate after reading the raw values so the
    # reference does not depend on ordered projection of the wrapped partition.
    record("truncate_range_with_wrapped_partition", "truncate_limits", ["id"], [[1], [2], [3], [4]],
           where="amount < 0", planned_files=2, reference_where="CAST(CAST(amount AS STRING) AS BIGINT) < 0")
    record("truncate_lower_bound_in_wrapped_partition", "truncate_limits", ["id"], [[2], [3], [4], [5], [6]],
           where="amount >= -9223372036854775807",
           reference_where="CAST(CAST(amount AS STRING) AS BIGINT) >= -9223372036854775807")

    spark.sql("CREATE TABLE fixture.checks.date_bounds (id BIGINT, order_date DATE) USING iceberg "
              "TBLPROPERTIES ('format-version'='2')")
    spark.sql("INSERT INTO fixture.checks.date_bounds VALUES (1, DATE '2026-12-08')")
    spark.sql("INSERT INTO fixture.checks.date_bounds VALUES (2, DATE '2026-12-15')")
    spark.sql("ALTER TABLE fixture.checks.date_bounds SET TBLPROPERTIES "
              "('write.metadata.metrics.column.order_date'='none')")
    spark.sql("SELECT CAST(id AS BIGINT) AS id, order_date FROM VALUES "
              "(3, DATE '2026-12-14'), (4, DATE '2026-12-01'), (5, NULL) "
              "AS batch(id, order_date)").coalesce(1).writeTo("fixture.checks.date_bounds").append()
    assert spark.sql("SELECT COUNT(*) FROM fixture.checks.date_bounds.files").first()[0] == 3
    record("date_bounds_with_missing_metrics", "date_bounds", ["id"], [[1], [3]],
           where=window, planned_files=2)
    record("count_unpartitioned_date_filter", "date_bounds", ["COUNT(*)"], [[2]],
           where=window, metadata_count=False)

    spark.sql("CREATE TABLE fixture.checks.date_row_groups (order_date DATE, payload STRING) "
              "USING iceberg TBLPROPERTIES ('format-version'='2', "
              "'write.parquet.row-group-size-bytes'='16384', 'write.parquet.compression-codec'='uncompressed')")
    spark.sql("INSERT INTO fixture.checks.date_row_groups "
              "SELECT IF(id < 1000, DATE '2026-12-08', DATE '2026-12-15'), sha2(CAST(id AS STRING), 256) "
              "FROM range(0, 16000, 1, 1)")
    assert spark.sql("SELECT COUNT(*) FROM fixture.checks.date_row_groups.files").first()[0] == 1
    record("date_parquet_row_groups", "date_row_groups", ["SUM(LENGTH(payload))"], [[64000]],
           where=window, planned_files=1, compare_row_group_io=True)

    spark.sql("CREATE TABLE fixture.checks.count_splits (order_date DATE, payload STRING) "
              "USING iceberg TBLPROPERTIES ('format-version'='2', "
              "'write.parquet.row-group-size-bytes'='16384', "
              "'write.parquet.compression-codec'='uncompressed', 'read.split.target-size'='65536')")
    spark.table("fixture.checks.date_row_groups").coalesce(1).writeTo("fixture.checks.count_splits").append()
    assert spark.sql("SELECT COUNT(*) FROM fixture.checks.count_splits.files").first()[0] == 1
    record("count_split_data_file", "count_splits", ["COUNT(*)"], [[16000]],
           metadata_count=True, split_count=True)

    # A nested column comes first so row-count-only SELECT must choose a
    # readable scalar, even if there are trailing nested columns as well.
    spark.sql("CREATE TABLE fixture.checks.nested_orders ("
              "address STRUCT<city:STRING>, order_id BIGINT, customer_id BIGINT, "
              "items ARRAY<INT>, attrs MAP<STRING,STRING>) USING iceberg "
              "TBLPROPERTIES ('format-version'='2')")
    spark.sql("INSERT INTO fixture.checks.nested_orders VALUES "
              "(named_struct('city','Shanghai'),1001,101,array(11,12),map('channel','app')), "
              "(NULL,1002,102,NULL,NULL)")
    record("nested_before_append", "nested_orders", ["order_id", "customer_id"], [[1001,101], [1002,102]])
    spark.sql("INSERT INTO fixture.checks.nested_orders VALUES "
              "(named_struct('city','Beijing'),1003,101,array(13),map('channel','web'))")
    record("nested_current", "nested_orders", ["order_id", "customer_id"], [[1001,101], [1002,102], [1003,101]])
    spark.sql("CREATE TABLE fixture.checks.nested_v1 (attrs MAP<STRING,STRING>, order_id BIGINT) "
              "USING iceberg TBLPROPERTIES ('format-version'='1')")
    spark.sql("INSERT INTO fixture.checks.nested_v1 VALUES (map('channel','app'), 2001)")
    record("nested_v1_scalar", "nested_v1", ["order_id"], [[2001]])

    spark.sql("CREATE TABLE fixture.checks.deep_nested (id BIGINT, "
              "detail STRUCT<city:STRING,amount:DECIMAL(38,35),b:BINARY>, "
              "items ARRAY<STRUCT<qty:INT>>, attrs MAP<INT,ARRAY<STRING>>) USING iceberg "
              "TBLPROPERTIES ('format-version'='2')")
    spark.sql("INSERT INTO fixture.checks.deep_nested VALUES "
              "(1,named_struct('city','上海','amount',CAST(0.12345678901234567890123456789012345 AS DECIMAL(38,35)), 'b', X'00FF'),array(named_struct('qty',4),NULL),map(10,array('x',NULL),20,NULL)),"
              "(2,NULL,array(),map()),(3,NULL,NULL,NULL)")
    record("nested_json_reference", "deep_nested", ["id", "detail.city", "cast(detail.amount as string)",
           "items[0].qty", "size(items)", "attrs[10][0]"], [[1,"上海","0.12345678901234567890123456789012345",4,2,"x"],
           [2,None,None,None,0,None],[3,None,None,None,-1,None]])
    for version in (1,2):
        raw = f"raw_types_v{version}"
        write_raw_types(raw,version,False)
        record(f"{raw}_before",raw,["id","uid","hex(b4)","hex(b8)"],
               [[1,"550e8400-e29b-41d4-a716-446655440000","0000FF20","0001020304FEFF00"],[2,None,None,None]])
        write_raw_types(raw,version,True)
        record(f"{raw}_current",raw,["id","uid","hex(b4)","hex(b8)"],
               [[1,"550e8400-e29b-41d4-a716-446655440000","0000FF20","0001020304FEFF00"],
                [2,None,None,None],[3,"00000000-0000-0000-0000-000000000000","FFFFFFFF","0000000000000000"]])

    spark.sql("CREATE TABLE fixture.checks.typed_metrics (id BIGINT, p INT, k STRING, "
              "amount DECIMAL(18,2), ntz TIMESTAMP_NTZ, tz TIMESTAMP) USING iceberg PARTITIONED BY (p) "
              "TBLPROPERTIES ('format-version'='2', 'write.delete.mode'='merge-on-read')")
    spark.sql("INSERT INTO fixture.checks.typed_metrics VALUES "
              "(1,1,'A',-12.50,TIMESTAMP_NTZ '2026-01-01 00:00:00.000001',TIMESTAMP '2026-01-01 00:00:00.000001'),"
              "(2,1,'A ',-12.40,TIMESTAMP_NTZ '2026-01-01 00:00:00.000002',TIMESTAMP '2026-01-01 00:00:00.000002'),"
              "(3,1,'A x',-12.30,TIMESTAMP_NTZ '2026-01-01 00:00:00.000003',TIMESTAMP '2026-01-01 00:00:00.000003'),"
              "(4,2,'a',100.00,TIMESTAMP_NTZ '2026-02-01 00:00:00',TIMESTAMP '2026-02-01 00:00:00'),"
              "(5,2,'B',200.00,TIMESTAMP_NTZ '2026-02-02 00:00:00',TIMESTAMP '2026-02-02 00:00:00'),"
              "(6,3,NULL,NULL,NULL,NULL),"
              "(7,1,'A  ',-12.40,TIMESTAMP_NTZ '2026-01-01 00:00:00.000002',TIMESTAMP '2026-01-01 00:00:00.000002')")
    spark.sql("DELETE FROM fixture.checks.typed_metrics WHERE id = 7")
    record("typed_static_text", "typed_metrics", ["id"], [[1], [2]],
           where="k = 'A'", reference_where="rtrim(k) = 'A'", planned_files=1)
    record("typed_static_text_ci", "typed_metrics", ["id"], [[1], [2], [4]],
           where="k COLLATE utf8mb4_general_ci = 'a'", reference_where="lower(rtrim(k)) = 'a'")
    record("typed_static_decimal", "typed_metrics", ["id"], [[1]],
           where="amount < -12.40", planned_files=1)
    record("typed_static_timestamp", "typed_metrics", ["id"], [[1], [2]],
           where="ntz < '2026-01-01 00:00:00.000003'", planned_files=1)
    record("typed_static_zoned_timestamp", "typed_metrics", ["id"], [[1], [2]],
           where="tz < '2026-01-01 08:00:00.000003'", time_zone="+08:00", planned_files=1)

    decimal_bounds = "decimal_bounds"
    spark.sql(f"CREATE TABLE fixture.checks.{decimal_bounds} (id BIGINT, amount DECIMAL(38,18)) "
              "USING iceberg PARTITIONED BY (id)")
    max_amount = "99999999999999999999.999999999999999999"
    spark.sql(f"INSERT INTO fixture.checks.{decimal_bounds} VALUES "
              "(1,0.3),(2,0.33331),(3,0.33332),(4,0.333333333),(5,0.333333334),"
              "(6,0.4),(7,-0.33332),(8,-0.4),(9,-0.333333333),(10,0),"
              f"(11,{max_amount}),(12,-{max_amount})")
    assert spark.sql(f"SELECT COUNT(*) FROM fixture.checks.{decimal_bounds}.data_files").first()[0] == 12
    # Spark and TiDB fold decimal division to different scales. Use TiDB's
    # exact comparison bound in the Spark reference.
    record("decimal_folded_less", decimal_bounds, ["id"], [[1], [2], [3], [7], [8], [9], [10], [12]],
           where="amount < 1/3", reference_where="amount < 0.333333333", planned_files=8)
    record("decimal_folded_equal", decimal_bounds, ["id"], [[4]],
           where="amount = 1/3", reference_where="amount = 0.333333333", planned_files=1)
    record("decimal_folded_negative", decimal_bounds, ["id"], [[1], [2], [3], [4], [5], [6], [7], [10], [11]],
           where="amount > -1/3", reference_where="amount > -0.333333333", planned_files=9)
    record("decimal_max_precision", decimal_bounds, ["id"], [[11]],
           where=f"amount = {max_amount}", planned_files=1)
    record("decimal_min_precision", decimal_bounds, ["id"], [[12]],
           where=f"-{max_amount} = amount", planned_files=1)
    record("decimal_scale_fallback", decimal_bounds, ["id"], [[1], [2], [3], [4], [7], [8], [9], [10], [12]],
           where="amount < 0.3333333330000000001", reference_where="amount <= 0.333333333", planned_files=12)
    record("decimal_precision_fallback", decimal_bounds, ["id"], [],
           where="amount > 100000000000000000000.0", planned_files=12)

    spark.sql("CREATE TABLE fixture.checks.m2_metrics (id BIGINT, k BIGINT, d DATE, payload STRING) "
              "USING iceberg PARTITIONED BY (days(d)) TBLPROPERTIES ('format-version'='2', "
              "'write.parquet.row-group-size-bytes'='16384','write.parquet.compression-codec'='uncompressed', "
              "'write.delete.mode'='merge-on-read')")
    spark.sql("INSERT INTO fixture.checks.m2_metrics SELECT id, "
              "IF(id<1000,42,90),DATE '2026-12-08',sha2(CAST(id AS STRING),256) FROM range(0,4096,1,1)")
    spark.sql("ALTER TABLE fixture.checks.m2_metrics SET TBLPROPERTIES ('write.metadata.metrics.column.k'='none')")
    spark.sql("INSERT INTO fixture.checks.m2_metrics SELECT id, IF(id=5000,42,NULL), DATE '2026-12-09', "
              "sha2(CAST(id AS STRING),256) FROM range(5000,5005,1,1)")
    spark.sql("ALTER TABLE fixture.checks.m2_metrics UNSET TBLPROPERTIES ('write.metadata.metrics.column.k')")
    spark.sql("INSERT INTO fixture.checks.m2_metrics SELECT id,199,DATE '2026-12-10',sha2(CAST(id AS STRING),256) FROM range(8000,9000,1,1)")
    assert spark.sql("SELECT COUNT(*) FROM fixture.checks.m2_metrics.data_files").first()[0] == 3
    spark.sql("DELETE FROM fixture.checks.m2_metrics WHERE id IN (10,1010)")
    record("m2_static_range", "m2_metrics", ["COUNT(*)", "SUM(LENGTH(payload))"], [[1000,64000]],
           where="k >= 41 AND k < 43")
    record("m2_static_in", "m2_metrics", ["COUNT(*)", "SUM(LENGTH(payload))"], [[1000,64000]],
           where="k IN (42,-9223372036854775808)")
    spark.sql("CREATE TABLE fixture.checks.m2_no_metrics (id BIGINT, k BIGINT) USING iceberg "
              "TBLPROPERTIES ('write.metadata.metrics.default'='none')")
    spark.sql("INSERT INTO fixture.checks.m2_no_metrics VALUES (1,42),(2,NULL),(3,199)")

    pinned = next(c for c in cases if c["name"] == "v2_pinned_before_delete")
    tag_rows = spark.sql("SELECT id, category FROM fixture.checks.v2_pos VERSION AS OF 'nov_close'")
    assert sorted(([str(r.id), r.category] for r in tag_rows.collect()), key=json.dumps) == pinned["rows"]
    pinned["tag"] = "nov_close"

    metadata_cases = {"v1_pinned_before_append", "v1_current", "v2_pinned_before_delete",
                      "v2_position_delete", "v2_evolved_schema_and_partition", "v2_equality_delete",
                      "day_and_month_range_after_delete", "v2_types_utc"}
    for case in cases:
        if case["name"] not in metadata_cases:
            continue
        files = spark.read.option("snapshot-id", str(case["snapshot"])).table(
            f"fixture.checks.{case['table']}.files")
        case["live_files"] = [
            dict(content=row.content, spec_id=row.spec_id, path=row.file_path,
                 file_format=row.file_format, records=row.record_count, size=row.file_size_in_bytes)
            for row in files.select("content", "spec_id", "file_path", "file_format",
                                    "record_count", "file_size_in_bytes").collect()
        ]
        assert case["live_files"], case["name"]

    def runtime(name, table, key, sql_type, values_sql, opens, *, zone="+00:00", baseline=None, session_values_sql=None, fallback=None, compact_rows=False, profile_exact_buckets=False):
        snapshot = latest(table) if baseline is None else baseline["snapshot"]
        # A real Spark JOIN gives the reference multiset, including duplicate build keys.
        spark.conf.set("spark.sql.session.timeZone", zone)
        try:
            rows = spark.sql(
                f"SELECT o.id FROM fixture.checks.{table} VERSION AS OF {snapshot} o "
                f"JOIN (VALUES {values_sql}) AS d(k, grp) ON o.{key}=d.k WHERE d.grp=1"
            ).collect()
        finally:
            spark.conf.set("spark.sql.session.timeZone", "UTC")
        cases.append(dict(name=name, table=table, snapshot=snapshot,
                          metadata_location=baseline["metadata_location"] if baseline else metadata_location(table),
                          columns=["COUNT(*)"] if compact_rows else ["id"], predicate=None, where="", planned_files=None,
                          time_zone=zone, rows=select(table, ["COUNT(*)"] if compact_rows else ["id"], snapshot, None, "+00:00", "")))
        runtime_cases.append(dict(name=name, key=key, sql_type=sql_type, zone=zone, snapshot=snapshot,
                                  values_sql=session_values_sql or values_sql, opens=opens,
                                  rows=sorted(str(row.id) for row in rows), spark_values_sql=values_sql, fallback=fallback, reference="Spark",
                                  profile_exact_buckets=profile_exact_buckets))

    spark.sql("CREATE TABLE fixture.checks.runtime_manifests (id BIGINT, k INT) USING iceberg "
              "PARTITIONED BY (k) TBLPROPERTIES ('commit.manifest-merge.enabled'='false', "
              "'write.metadata.metrics.default'='none')")
    for key in range(12):
        spark.sql(f"INSERT INTO fixture.checks.runtime_manifests VALUES ({key},{key})")
    assert spark.sql("SELECT COUNT(*) FROM fixture.checks.runtime_manifests.manifests").first()[0] == 12
    runtime("runtime_m2_metrics", "m2_metrics", "k", "BIGINT", "(42L,1),(199L,2)", [3,2],
            session_values_sql="(42,1),(199,2)", compact_rows=True)
    # Includes 199 in the Build to retain all three files; mixed 42/90 row
    # groups in the first file can still be discarded without losing deletes.
    runtime("runtime_m2_rowgroups", "m2_metrics", "k", "BIGINT", "(42L,1),(199L,1)", [3,3],
            session_values_sql="(42,1),(199,1)", compact_rows=True, fallback="high candidate coverage")
    runtime("runtime_m2_no_metrics", "m2_no_metrics", "k", "BIGINT", "(42L,1)", None,
            session_values_sql="(42,1)", fallback="no comparable file metrics")
    files = spark.sql("SELECT COUNT(*) FROM fixture.checks.m2_no_metrics.data_files").first()[0]
    runtime_cases[-1]["opens"] = [files,files]
    runtime("runtime_manifests", "runtime_manifests", "k", "INT", "(1,1),(10,1),(2,2)", [12,2])
    runtime_cases[-1]["manifest_opens"] = [12,2]

    spark.sql("CREATE TABLE fixture.checks.runtime_cost_probe (id BIGINT, k INT) USING iceberg PARTITIONED BY (k)")
    spark.sql("INSERT INTO fixture.checks.runtime_cost_probe SELECT id, 8 FROM range(0,4096)")
    assert spark.sql("SELECT COUNT(*) FROM fixture.checks.runtime_cost_probe.data_files").first()[0] == 1
    runtime("runtime_cost_probe", "runtime_cost_probe", "k", "INT", "(17,1)", [1,0])

    runtime("runtime_int_bucket", "bucket_parts", "customer_id", "INT", "(8,1),(8,1),(5,2),(NULL,1)", [4,2])
    runtime("runtime_int_truncate", "truncate_parts", "amount", "INT", "(-1,1),(-1,1),(10,2)", [7,2])
    runtime("runtime_long_min", "truncate_limits", "amount", "BIGINT",
            "(-9223372036854775808L,1),(10L,2)", [4,1], session_values_sql="(-9223372036854775808,1),(10,2)")
    runtime("runtime_date_old", "date_parts", "order_date", "DATE",
            "(DATE '2026-12-08',1)", [3,1], baseline=next(c for c in cases if c["name"] == "day_range_before_delete"))
    runtime("runtime_date_evolved", "date_parts", "order_date", "DATE",
            "(DATE '2026-12-08',1),(DATE '2026-12-08',1),(DATE '2026-12-14',1),(DATE '2026-12-10',1),(DATE '1970-01-01',2)", [8,3])
    runtime("runtime_eq_delete", "v2_eq", "id", "INT", "(11,1),(12,1),(NULL,1)", [2,1])

    spark.sql("CREATE TABLE fixture.checks.runtime_partial (id BIGINT, k INT) USING iceberg")
    spark.sql("INSERT INTO fixture.checks.runtime_partial VALUES (1,-2147483648), (2,42)")
    spark.sql("ALTER TABLE fixture.checks.runtime_partial ADD PARTITION FIELD truncate(10,k)")
    spark.sql("INSERT INTO fixture.checks.runtime_partial VALUES (3,-2147483648), (4,-2147483647), (5,42)")
    runtime("runtime_partial", "runtime_partial", "k", "INT", "(-2147483648,1)", [4,3])

    spark.sql("CREATE TABLE fixture.checks.runtime_many (id BIGINT, k INT) USING iceberg PARTITIONED BY (bucket(8,k))")
    spark.sql("INSERT INTO fixture.checks.runtime_many SELECT id, CAST(id AS INT) FROM range(0,2400)")
    # Ask the Iceberg Java writer which keys share bucket 0, rather than
    # shaping the fixture with the same Go hash used by the reader.
    transform = spark._jvm.org.apache.iceberg.transforms.Transforms.bucket(8)
    bound = transform.bind(spark._jvm.org.apache.iceberg.types.Types.IntegerType.get())
    concentrated = [k for k in range(2400) if bound.apply(k) == 0][:275]
    assert len(concentrated) == 275
    runtime("runtime_many", "runtime_many", "k", "INT", ",".join(f"({k},1)" for k in concentrated), [8,1])

    # 4097 distinct keys in one bucket must use the bounded bucket projection.
    spark.sql("CREATE TABLE fixture.checks.runtime_bloom_probe (id BIGINT, k INT) USING iceberg PARTITIONED BY (bucket(8,k))")
    spark.sql("INSERT INTO fixture.checks.runtime_bloom_probe SELECT id,CAST(id AS INT) FROM range(0,240,1,1)")
    beyond_budget = [k for k in range(50000) if bound.apply(k) == 0][:4097]
    assert len(beyond_budget) == 4097
    runtime("runtime_bloom_probe", "runtime_bloom_probe", "k", "INT",
            ",".join(f"({k},1)" for k in beyond_budget), [8,1], compact_rows=True)
    runtime("runtime_large_buckets_dense", "runtime_bloom_probe", "k", "INT",
            ",".join(f"({k},1)" for k in range(4097)), [8,8], compact_rows=True,
            fallback="high candidate coverage")
    evolved_transform = spark._jvm.org.apache.iceberg.transforms.Transforms.bucket(16)
    evolved_bound = evolved_transform.bind(spark._jvm.org.apache.iceberg.types.Types.IntegerType.get())
    matched_bucket = evolved_bound.apply(8)
    evolved_keys = list(islice((k for k in range(100000) if evolved_bound.apply(k) == matched_bucket), 4097))
    assert len(evolved_keys) == 4097 and 8 in evolved_keys and 3 not in evolved_keys and 5 not in evolved_keys
    runtime("runtime_large_buckets_evolved", "bucket_parts", "customer_id", "INT",
            ",".join(f"({k},1)" for k in evolved_keys), [4,2], compact_rows=True)
    # Exact projection oracle: filter the native Build by the same bucket's
    # fixture keys before TOGGLE testing, while retaining all JOIN matches.
    bucket_matches = [k for k in beyond_budget if k < 240]
    runtime("runtime_projected_oracle", "runtime_bloom_probe", "k", "INT",
            ",".join(f"({k},1)" for k in bucket_matches), [8,1], compact_rows=True)
    one_per_bucket = [next(k for k in range(240) if bound.apply(k)==bucket) for bucket in range(8)]
    runtime("runtime_buckets_dense", "runtime_bloom_probe", "k", "INT",
            ",".join(f"({k},1)" for k in one_per_bucket), [8,8], compact_rows=True,
            fallback="high candidate coverage")

    for label, first, second in (("identity", "k", None), ("bucket", "bucket(16,k)", "bucket(32,k)"),
                                  ("truncate", "truncate(1,k)", "truncate(2,k)")):
        table = f"runtime_text_{label}"
        spark.sql(f"CREATE TABLE fixture.checks.{table} (id BIGINT, k STRING) USING iceberg "
                  f"PARTITIONED BY ({first}) TBLPROPERTIES ('write.metadata.metrics.default'='none', "
                  "'write.object-storage.enabled'='true', 'write.object-storage.partitioned-paths'='false')")
        spark.sql(f"INSERT INTO fixture.checks.{table} VALUES (1,'中𠮷'),(2,'中龍'),(3,'A'),(4,'A '),(5,''),(6,NULL)")
        if second:
            spark.sql(f"ALTER TABLE fixture.checks.{table} REPLACE PARTITION FIELD {first} WITH {second}")
            spark.sql(f"INSERT INTO fixture.checks.{table} VALUES (7,'中𠮷'),(8,'中𠮷x'),(9,'a'),(10,'乙')")
        runtime(table, table, "k", "VARBINARY(100)", "('中𠮷',1),('A',1),('',1),(NULL,1),('a',2)",
                {"identity":[6,3], "bucket":[10,4], "truncate":[7,4]}[label])
        if label == "identity":
            runtime("runtime_text_pad_space", table, "k", "VARCHAR(100) COLLATE utf8mb4_bin",
                    "('A',1)", [6,6], fallback="ineligible")
            # Spark is byte-exact here; SQL PAD SPACE deliberately matches A and A-space.
            runtime_cases[-1].update(rows=["3", "4"], reference="unfiltered SQL semantics")

    for with_zone in (False, True):
        table = "runtime_timestamp" if with_zone else "runtime_datetime"
        input_type = "TIMESTAMP_LTZ" if with_zone else "TIMESTAMP_NTZ"
        spark.sql(f"CREATE TABLE fixture.checks.{table} (id BIGINT, k {input_type}) USING iceberg PARTITIONED BY (hours(k))")
        literal = "TIMESTAMP" if with_zone else "TIMESTAMP_NTZ"
        first = "1970-01-01 00:00:01" if with_zone else "1969-12-31 23:59:59.999999"
        second = "1970-01-01 01:00:00" if with_zone else "1970-01-01 00:00:00"
        spark.sql(f"INSERT INTO fixture.checks.{table} VALUES "
                  f"(1,{literal} '{first}'),(2,{literal} '{second}'),"
                  f"(3,{literal} '2026-12-15 12:59:59.123456'),(4,{literal} '2026-12-15 13:00:00'),(5,NULL)")
        if with_zone:
            runtime(table, table, "k", "TIMESTAMP(6)",
                    "(TIMESTAMP '2026-12-15 20:59:59.123456+08:00',1)", [5,1], zone="+08:00",
                    session_values_sql="('2026-12-15 20:59:59.123456',1)")
        else:
            runtime(table, table, "k", "DATETIME(6)",
                    "(TIMESTAMP_NTZ '1969-12-31 23:59:59.999999',1),(TIMESTAMP_NTZ '2026-12-15 12:59:59.123456',1)", [5,2],
                    session_values_sql="('1969-12-31 23:59:59.999999',1),('2026-12-15 12:59:59.123456',1)")

    spark.sql("CREATE TABLE fixture.checks.runtime_overlap (id BIGINT, k TIMESTAMP) USING iceberg PARTITIONED BY (hours(k))")
    spark.sql("INSERT INTO fixture.checks.runtime_overlap VALUES "
              "(1,TIMESTAMP '2026-11-01 01:30:00-07:00'),(2,TIMESTAMP '2026-11-01 01:30:00-08:00'),"
              "(3,TIMESTAMP '2026-11-01 03:00:00-08:00')")
    runtime("runtime_overlap", "runtime_overlap", "k", "TIMESTAMP(6)", "(TIMESTAMP '2026-11-01 01:30:00-07:00',1)",
            [3,3], zone="America/Los_Angeles", session_values_sql="('2026-11-01 01:30:00',1)", fallback="unsafe build key")
    # TiDB's SQL JOIN compares wall time in this zone; Spark compares instants.
    runtime_cases[-1].update(rows=["1", "2"], reference="unfiltered SQL semantics")

    (root / "runtime-cases.json").write_text(json.dumps(runtime_cases, indent=2) + "\n")
    create_timestamp_history()
    (root / "cases.json").write_text(json.dumps(cases, indent=2) + "\n")
    if opts.stage_smoke_s3:
        stage_smoke(cases)


def stage_smoke(cases):
    names = {"v1_current", "v2_pinned_before_delete", "v2_position_delete", "v2_equality_delete",
             "year_range_after_partition_evolution", "bucket_equality_after_partition_evolution",
             "truncate_range_after_partition_evolution", "truncate_exclusive_negative_boundary",
             "truncate_range_with_wrapped_partition"}
    selected = [case for case in cases if case["name"] in names or case["name"].startswith("runtime_")]
    target_root = "s3://tilake-smoke/warehouse"
    metadata = {}
    mapping = []
    for table in sorted({case["table"] for case in selected}):
        source = Path(unquote(urlsplit(metadata_location(table)).path))
        current = json.loads(source.read_text())
        target = f"{target_root}/{table}"
        stage = (root / "smoke-stage" / table).as_uri().replace("file:///", "file:/", 1)
        rewritten = spark.sql(
            "CALL fixture.system.rewrite_table_path("
            f"table => 'checks.{table}', source_prefix => '{current['location']}', "
            f"target_prefix => '{target}', staging_location => '{stage}')"
        ).first()
        copy_plan = Path(unquote(urlsplit(rewritten.file_list_location).path))
        files = [copy_plan] if copy_plan.is_file() else sorted(copy_plan.glob("*.csv"))
        for file in files:
            with file.open() as stream:
                mapping.extend(csv.reader(stream))
        destinations = {destination for _, destination in mapping}
        for case in selected:
            if case["table"] == table:
                basename = Path(urlsplit(case["metadata_location"]).path).name
                location = f"{target}/metadata/{basename}"
                if location not in destinations:
                    raise RuntimeError(f"missing rewritten metadata for {case['name']}")
                metadata[case["name"]] = location
    (root / "smoke-s3.json").write_text(json.dumps(dict(root=target_root, mapping=mapping, metadata=metadata)))


def write_raw_types(name, version, append):
    j = spark.sparkContext._jvm
    iceberg = j.org.apache.iceberg
    props = j.java.util.HashMap()
    props.put("uri", f"jdbc:sqlite:{root / 'catalog.db'}")
    props.put("warehouse", warehouse_uri)
    props.put("jdbc.schema-version", "V1")
    catalog = iceberg.jdbc.JdbcCatalog()
    catalog.setConf(spark.sparkContext._jsc.hadoopConfiguration())
    catalog.initialize("fixture", props)
    try:
        ident = iceberg.catalog.TableIdentifier.parse("checks." + name)
        t = iceberg.types.Types
        if append:
            tbl = catalog.loadTable(ident)
        else:
            fields = j.java.util.ArrayList()
            fields.add(t.NestedField.required(1,"id",t.IntegerType.get()))
            fields.add(t.NestedField.optional(2,"uid",t.UUIDType.get()))
            fields.add(t.NestedField.optional(3,"b4",t.FixedType.ofLength(4)))
            fields.add(t.NestedField.optional(4,"b8",t.FixedType.ofLength(8)))
            properties = j.java.util.HashMap()
            properties.put("format-version", str(version))
            tbl = catalog.createTable(ident,iceberg.Schema(fields),iceberg.PartitionSpec.unpartitioned(),properties)
        file = tbl.io().newOutputFile(tbl.location() + ("/data/append.parquet" if append else "/data/base.parquet"))
        writer = iceberg.data.GenericAppenderFactory(tbl.schema(),tbl.spec()).newDataWriter(
            iceberg.encryption.EncryptedFiles.plainAsEncryptedOutput(file),iceberg.FileFormat.PARQUET,None)
        values = [(3,"00000000-0000-0000-0000-000000000000","ffffffff","0000000000000000")] if append else [
            (1,"550e8400-e29b-41d4-a716-446655440000","0000ff20","0001020304feff00"),(2,None,None,None)]
        try:
            for id_,uid,b4,b8 in values:
                row=iceberg.data.GenericRecord.create(tbl.schema())
                row.setField("id",id_)
                row.setField("uid",j.java.util.UUID.fromString(uid) if uid else None)
                row.setField("b4",bytearray.fromhex(b4) if b4 else None)
                row.setField("b8",bytearray.fromhex(b8) if b8 else None)
                writer.write(row)
        finally:
            writer.close()
        tbl.newAppend().appendFile(writer.toDataFile()).commit()
    finally:
        catalog.close()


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
    partition = java_iceberg.PartitionData(table.spec().partitionType())
    partition.set(0, 10)
    writer = writer_factory.newEqDeleteWriter(output, java_iceberg.FileFormat.PARQUET, partition)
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
