"""Compare mixed four-table JOINs on pinned Spark Iceberg snapshots."""

from argparse import ArgumentParser
from contextlib import ExitStack
import itertools
import json
import os
from pathlib import Path
import re
import time
from urllib.parse import unquote, urlsplit

from run_bench import distribution, execute, explain, launch_cluster, plan_comparison, timed
from readonly_smoke import ReadTrace


def main():
    parser = ArgumentParser(description=__doc__)
    parser.add_argument("--fixture", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    for binary in ("tidb", "pd", "tikv", "rustfs"):
        parser.add_argument(f"--{binary}", type=Path, required=True)
    parser.add_argument("--samples", type=int, default=21)
    parser.add_argument("--procs", type=int, default=2)
    parser.add_argument("--audit-only", action="store_true")
    args = parser.parse_args()
    if args.samples < 1 or args.procs < 1:
        parser.error("--samples and --procs must be positive")
    for name in ("tidb", "pd", "tikv", "rustfs", "out"):
        setattr(args, name, getattr(args, name).resolve())
    args.readers, args.tidb_gomemlimit = 1, "700MiB"
    fixture = json.loads((args.fixture / "fixture.json").read_text())
    # The statements constrain p=1. Keep all manifests and metadata,
    # but skip uploading the unrelated p=2 Parquet files.
    fixture["mapping"] = [
        pair for pair in fixture["mapping"]
        if "/data/p=2/" not in unquote(urlsplit(pair[1]).path)
    ]
    args.out.mkdir()
    with ExitStack() as stack:
        trace = None

        def trace_endpoint(port):
            nonlocal trace
            trace = ReadTrace(stack, port)
            return trace.endpoint

        connect, _ = launch_cluster(stack, args, fixture, customers=1024, trace_endpoint=trace_endpoint)
        with connect() as connection:
            if args.audit_only:
                audit_joins(connection, trace, args, fixture)
            else:
                measure_joins(connection, trace, args, fixture)


def facts(snapshot):
    return f"lake_bench.bench.orders FOR VERSION AS OF {snapshot} AS o"


def save(args, name, data):
    (args.out / f"{name}.json").write_text(json.dumps(data, indent=2, default=str) + "\n")


def join_sql(snapshot, where, order, explicit):
    names = dict(o=facts(snapshot), c="app.customers c", s="app.stores s", b="app.bands b")
    edges = (
        ("o", "c", "o.customer_id=c.id"),
        ("o", "s", "o.store_id=s.id"),
        ("c", "b", "c.segment=b.id"),
    )
    seen = {order[0]}
    parts = ["SELECT COUNT(o.id), SUM(o.id) FROM " + names[order[0]]]
    for alias in order[1:]:
        linked = [condition for a, b, condition in edges
                  if alias in (a, b) and (b if alias == a else a) in seen]
        if not linked:
            return None
        parts.append((" STRAIGHT_JOIN " if explicit else " JOIN ") + names[alias] + " ON " + linked[0])
        seen.add(alias)
    return "".join(parts) + " WHERE " + where


def load_bands(connection):
    execute(connection, "CREATE TABLE app.bands (id BIGINT PRIMARY KEY, active BIGINT, INDEX(active))")
    execute(connection, "INSERT INTO app.bands SELECT id, id % 2 FROM app.customers WHERE id < 997")
    execute(connection, "ANALYZE TABLE app.bands")


def audit_joins(connection, trace, args, fixture):
    load_bands(connection)
    settings = execute(connection, "SELECT @@tidb_opt_enable_advanced_join_reorder, @@tidb_opt_join_reorder_threshold")
    assert settings == ((1, 0),), settings
    trace.reset_cache("manifest")
    log_path = args.out / "tidb.log"
    snapshot = fixture["snapshot"]
    results = {}
    budget = os.environ["TILAKE_JOIN_AUDIT_ESTIMATE_TIMEOUT"]
    for name, report in fixture["reports"].items():
        query = join_sql(snapshot, report["where"], "ocsb", False)
        exercise = {}
        for threshold in (0, 4):
            execute(connection, f"SET SESSION tidb_opt_join_reorder_threshold={threshold}")
            details = explain(connection, query, snapshot)
            assert execute(connection, query) == (tuple(report["expected"]),)
            scan = next(row for row in details["plan"] if "[iceberg]" in row[0])
            estimate = "snapshot" if budget == "0s" else "files"
            assert f"estimate:{estimate}" in scan[-3], scan[-3]
            log_position = log_path.stat().st_size
            start = time.perf_counter()
            plan = execute(connection, "EXPLAIN FORMAT='cost_trace' " + query)
            planning_ms = (time.perf_counter() - start) * 1000
            trace_scan = next(row for row in plan if "[iceberg]" in row[0])
            assert f"estimate:{estimate}" in trace_scan[-1], trace_scan
            with log_path.open("rb") as log:
                log.seek(log_position)
                rows = [json.loads(line[len(b"JOIN_AUDIT "):]) for line in log
                        if line.startswith(b"JOIN_AUDIT ")]
            assert any(row["kind"] == "winner" and row["vertex_count"] == 4 for row in rows), rows
            exercise[threshold] = dict(sql=query, result=report["expected"], planning_ms=planning_ms,
                                       trace=rows, traced_plan=plan, **details)
            print(name, threshold, scan[-3], [row for row in rows if row["kind"] == "winner"], flush=True)
        samples = {0: [], 4: []}
        for sample in range(args.samples + 1):
            thresholds = (0, 4) if sample % 2 == 0 else (4, 0)
            for threshold in thresholds:
                execute(connection, f"SET SESSION tidb_opt_join_reorder_threshold={threshold}")
                elapsed, _ = timed(connection, query, report["expected"])
                if sample:
                    samples[threshold].append(elapsed)
        for threshold, case in exercise.items():
            case["paired_execution"] = distribution(samples[threshold])
        results[name] = exercise
        save(args, "audit", results)


def measure_joins(connection, trace, args, fixture):
    load_bands(connection)
    all_results = {}
    snapshot = fixture["snapshot"]
    for name, report in fixture["reports"].items():
        where, expected = report["where"], tuple(report["expected"])
        default_sql = join_sql(snapshot, where, "ocsb", False)
        candidates = {"default": default_sql}
        for order in itertools.permutations("ocsb"):
            query = join_sql(snapshot, where, order, True)
            if query:
                candidates["".join(order)] = query
        cases, seen = {}, {}
        duplicates = {}
        for label, query in candidates.items():
            estimated = execute(connection, "EXPLAIN FORMAT='verbose' " + query)
            normalized = tuple((re.sub(r"_\d+", "", row[0]), row[3], row[4],
                                re.split(r", estimate:", row[-1], maxsplit=1)[0])
                               for row in estimated)
            if normalized in seen:
                duplicates[label] = seen[normalized]
                continue
            seen[normalized] = label
            details = explain(connection, query, snapshot)
            result = execute(connection, query)
            assert result == (expected,), (query, result, expected)
            planning = []
            planning_plans = []
            requests = []
            for _ in range(3):
                mark = trace.mark()
                start = time.perf_counter()
                planning_plans.append(execute(connection, "EXPLAIN FORMAT='verbose' " + query))
                planning.append((time.perf_counter() - start) * 1000)
                requests.append(trace.since(mark))
            cases[label] = dict(sql=query, result=result, planning=distribution(planning),
                                planning_plans=planning_plans, planning_requests=requests, **details)
        labels = list(cases)
        samples = {label: [] for label in cases}
        for sample in range(args.samples + 1):
            pivot = sample % len(labels)
            for label in labels[pivot:] + labels[:pivot]:
                elapsed, _ = timed(connection, cases[label]["sql"], expected)
                if sample > 0:
                    samples[label].append(elapsed)
        for label, case in cases.items():
            case.update(distribution(samples[label]))
        compared = plan_comparison(cases, labels, 1.25)
        expected_opens = 1 if name == "four_sparse" else 4
        assert cases["default"]["iceberg"]["data_files_opened"] == expected_opens, (name, cases["default"])
        if name == "four_dense_in_partition":
            assert any("app.customers.segment" in row[-3] and "app.bands.id" in row[-3]
                       and int(row[2]) < 1024 for row in cases["default"]["plan"] if "Join" in row[0]), cases["default"]["plan"]
        all_results[name] = dict(snapshot=snapshot, cases=cases, duplicates=duplicates, compared=compared)
        save(args, "joins", all_results)
        print(name, compared, flush=True)



if __name__ == "__main__":
    main()
