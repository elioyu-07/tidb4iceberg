"""Compare Iceberg JOIN file pruning on isolated TiLake and OceanBase lab instances.

Each engine must already expose the same immutable Iceberg snapshot. This
runner does not create catalogs or change a server's configuration. Configure
separate read-only SQL users and collect storage traces independently.
"""

import argparse
from collections import Counter
import json
import os
from pathlib import Path
import re
import time

import pymysql


# These cases have distinct pushed/static and build-only statements. Explicit
# mappings keep each engine's external-table syntax out of the comparison.
CASES = {
    "runtime_manifests": "o.k IN (1,10)",
    "runtime_text_identity": "o.k IN (CAST('中𠮷' AS BINARY), CAST('A' AS BINARY), CAST('' AS BINARY))",
    "runtime_int_bucket": "o.customer_id = 8",
    "runtime_date_old": "o.order_date = DATE '2026-12-08'",
}
IDENTIFIER = r"[A-Za-z_][A-Za-z0-9_]*"
TABLE = re.compile(rf"{IDENTIFIER}(?:\.{IDENTIFIER}){{1,2}}")


def execute(conn, text):
    with conn.cursor() as cursor:
        cursor.execute(text)
        return cursor.fetchall()


def collect(label, config, fixtures, selected, output_dir, full_rows):
    args = {k: config[k] for k in ("host", "port", "user")}
    if config.get("password_env"):
        args["password"] = os.environ[config["password_env"]]
    if config.get("tls_ca"):
        args.update(ssl_ca=config["tls_ca"], ssl_verify_cert=True, ssl_verify_identity=True)
    rows = {}
    with pymysql.connect(**args, autocommit=True, charset="utf8mb4", read_timeout=60) as conn:
        version, = execute(conn, "SELECT VERSION()")[0]
        if label == "oceanbase" and "5.0.1" not in (version + " " + str(execute(conn, "SHOW VARIABLES LIKE 'version_comment'"))):
            raise ValueError(f"{label}: expected OceanBase 5.0.1, got {version}")
        for name in selected:
            case = fixtures[name]
            mapping = config["cases"][name]
            lake, dim = mapping["lake"], mapping["dimension"]
            if not TABLE.fullmatch(lake) or not TABLE.fullmatch(dim):
                raise ValueError("Use explicit, unquoted qualified test table names")
            if mapping["snapshot"] != case["snapshot"]:
                raise ValueError(f"{label} {name}: declared snapshot differs from Spark reference")
            # OceanBase's registered table is pinned by the lab fixture. In
            # TiDB the query independently pins the declared snapshot ID.
            if label == "tidb":
                lake += f" FOR VERSION AS OF {case['snapshot']}"
            execute(conn, f"SET time_zone='{case['zone']}'")
            statements = {}
            # The dimension is VARBINARY for the exact string case. Attaching
            # binary collation to the UTF8MB4 Iceberg column yields error 1253.
            predicate = f"o.{case['key']}=d.k"
            if name == "runtime_text_identity" and label == "tidb":
                predicate += " COLLATE binary"
            # A no-JOIN SELECT of a physical data column cannot benefit from
            # dynamic filtering or a metadata-only COUNT(*). The full output
            # is checked against the paired Spark table snapshot.
            prefix = "SELECT o.id"
            if label == "tidb":
                prefix = f"SELECT /*+ HASH_JOIN_BUILD({dim.split('.')[-2]}.d) */ o.id"
            join = f"{prefix} FROM {lake} o JOIN {dim} d ON {predicate} WHERE d.grp=1"
            variants = {
                "full_scan": f"SELECT o.id FROM {lake} o",
                "static": join + " AND " + CASES[name],
                "join_only": join,
            }
            for variant, sql in variants.items():
                modes = ("ON", "OFF") if label == "tidb" and variant == "join_only" else ("ON",)
                for mode in modes:
                    key = variant + ("_off" if mode == "OFF" else "")
                    if label == "tidb":
                        # The static group must not borrow dynamic pruning.
                        setting = mode if variant == "join_only" else "OFF"
                        execute(conn, f"SET tidb_iceberg_dynamic_pruning={setting}")
                    plan = execute(conn, "EXPLAIN " + sql)
                    # Only this window is for storage reconciliation. Plan
                    # requests and other variants must not count toward it.
                    started = time.time_ns()
                    result = execute(conn, sql)
                    ended = time.time_ns()
                    actual = Counter(str(row[0]) for row in result)
                    expected = full_rows[name] if variant == "full_scan" else case["rows"]
                    if actual != Counter(expected):
                        raise AssertionError(f"{label} {name} {key}: result multiset differs from Spark")
                    statements[key] = dict(sql=sql, plan=plan, rows=dict(actual), started_ns=started, ended_ns=ended)
            if label == "tidb" and statements["join_only"]["plan"] != statements["join_only_off"]["plan"]:
                raise AssertionError(f"{label} {name}: the runtime toggle changed the physical plan")
            rows[name] = statements
            output = dict(version=version, results=rows, file_evidence="pending external storage trace")
            (output_dir / f"{label}.json").write_text(json.dumps(output, default=str, ensure_ascii=False, indent=2) + "\n")
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runtime-cases", type=Path, required=True, help="Spark fixture's runtime-cases.json")
    parser.add_argument("--engine", choices=("both", "tidb", "oceanbase"), default="both")
    parser.add_argument("--connections", type=Path, required=True, help="lab table mapping; passwords only via env references")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--case", choices=CASES, action="append")
    args = parser.parse_args()
    fixtures = {case["name"]: case for case in json.loads(args.runtime_cases.read_text())}
    full_rows = {case["name"]: [str(row[0]) for row in case["rows"]]
                 for case in json.loads(args.runtime_cases.with_name("cases.json").read_text())
                 if case["name"] in CASES}
    config = json.loads(args.connections.read_text())
    args.out.mkdir(parents=True, exist_ok=False)
    selected = args.case or list(CASES)
    if missing := set(selected) - (fixtures.keys() & full_rows.keys()):
        parser.error(f"regenerate the Spark fixture; missing cases: {sorted(missing)}")
    labels = ("tidb", "oceanbase") if args.engine == "both" else (args.engine,)
    for label in labels:
        collect(label, config[label], fixtures, selected, args.out, full_rows)
    print("SQL results captured; Iceberg file pruning remains unverified until storage traces are reconciled.")


if __name__ == "__main__":
    main()
