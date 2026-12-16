"""Run the mixed JOIN SQL and concurrent point reads against isolated TiLake."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
import os
from pathlib import Path
import re
import secrets
import ssl
import statistics
import subprocess
import sys
from tempfile import TemporaryDirectory
import threading
import time
from urllib.parse import unquote, urlsplit
from urllib.request import urlopen

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
import pymysql

from workload import CUSTOMERS, MIXED_REPORT, REPORTS, STORES, plan_hints, report_sql

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from readonly_smoke import free_ports, runtime_scan_stats, stop, wait_for


def distribution(samples):
    if not samples:
        return None
    ordered = sorted(samples)
    return dict(n=len(samples), p50_ms=statistics.median(samples),
                p95_ms=ordered[math.ceil(0.95 * len(samples)) - 1], samples_ms=samples)


def execute(connection, statement):
    with connection.cursor() as cursor:
        cursor.execute(statement)
        return cursor.fetchall() if cursor.description else ()


def timed(connection, statement, expected):
    start = time.perf_counter()
    rows = execute(connection, statement)
    end = time.perf_counter()
    if rows != (tuple(expected),):
        raise AssertionError(f"{statement}: got {rows!r}, expected {expected!r}")
    return (end - start) * 1000, end


def launch_cluster(stack, args, fixture, *, customers=CUSTOMERS, trace_endpoint=None):
    secure = Path(stack.enter_context(TemporaryDirectory(prefix="tilake-mixed-join-")))
    cert, key, token_file = (secure / name for name in ("cert.pem", "key.pem", "token"))
    token = secrets.token_urlsafe(30)
    token_file.write_text(token + "\n")
    subprocess.run([
        "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
        "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1",
        "-keyout", str(key), "-out", str(cert),
    ], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    s3_port, console, pd_port, pd_peer, kv_port, kv_status, port, status = free_ports(8)
    s3_url, pd_url, peer_url = (f"http://127.0.0.1:{p}" for p in (s3_port, pd_port, pd_peer))
    access, secret = "bench" + secrets.token_hex(8), secrets.token_hex(20)
    aws_env = dict(
        AWS_REGION="us-east-1", AWS_ACCESS_KEY_ID=access, AWS_SECRET_ACCESS_KEY=secret,
        AWS_ENDPOINT_URL_S3=trace_endpoint(s3_port) if trace_endpoint else s3_url,
        AWS_EC2_METADATA_DISABLED="true", SSL_CERT_FILE=str(cert),
    )

    def start(label, binary, *options, environment=None):
        log = stack.enter_context((args.out / f"{label}.log").open("wb"))
        process = subprocess.Popen(
            [str(binary), *options], cwd=args.out, stdout=log, stderr=subprocess.STDOUT,
            env={**os.environ, "GOMAXPROCS": str(args.procs), **(environment or {})},
        )
        stack.callback(stop, process)
        return process

    (args.out / "rustfs").mkdir()
    rustfs = start(
        "s3", args.rustfs, "server", "--address", f"127.0.0.1:{s3_port}",
        "--console-address", f"127.0.0.1:{console}", str(args.out / "rustfs"),
        environment=dict(RUSTFS_ACCESS_KEY=access, RUSTFS_SECRET_KEY=secret, RUST_LOG="warn"),
    )
    store = boto3.client(
        "s3", endpoint_url=s3_url, region_name="us-east-1", aws_access_key_id=access,
        aws_secret_access_key=secret,
        config=Config(connect_timeout=1, read_timeout=2, retries={"max_attempts": 0},
                      s3={"addressing_style": "path"}),
    )

    def bucket_ready():
        try:
            store.list_buckets()
            return True
        except (BotoCoreError, ClientError):
            return False

    wait_for(bucket_ready, [rustfs])
    metadata_url = urlsplit(fixture["metadata"])
    bucket = metadata_url.netloc
    store.create_bucket(Bucket=bucket)
    for source, destination in fixture["mapping"]:
        target = urlsplit(destination)
        if target.scheme != "s3" or target.netloc != bucket:
            raise ValueError("copy plan points outside the isolated S3 bucket")
        store.upload_file(unquote(urlsplit(source).path), bucket, target.path.lstrip("/"))
    with closing(store.get_object(Bucket=bucket, Key=metadata_url.path.lstrip("/"))["Body"]) as body:
        metadata = json.load(body)
    if metadata["current-snapshot-id"] != fixture["snapshot"]:
        raise AssertionError("uploaded metadata points to a different Spark snapshot")

    responses = {
        "/v1/config": {"defaults": {}, "overrides": {}},
        "/v1/namespaces/bench/tables": {"identifiers": [{"namespace": ["bench"], "name": "orders"}]},
        "/v1/namespaces/bench/tables/orders": {"metadata": metadata, "metadata-location": fixture["metadata"]},
    }

    class Catalog(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.headers.get("Authorization") != "Bearer " + token:
                self.send_error(401)
                return
            value = responses.get(urlsplit(self.path).path)
            if value is None:
                self.send_error(404)
                return
            body = json.dumps(value).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *_):
            pass

    catalog = stack.enter_context(ThreadingHTTPServer(("127.0.0.1", 0), Catalog))
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(cert, key)
    catalog.socket = tls.wrap_socket(catalog.socket, server_side=True)
    threading.Thread(target=catalog.serve_forever, daemon=True).start()
    stack.callback(catalog.shutdown)

    (args.out / "pd.toml").write_text("[replication]\nmax-replicas = 1\n")
    (args.out / "tikv.toml").write_text('[storage.block-cache]\ncapacity = "256MB"\n')
    pd = start("pd", args.pd, "--name=bench", "--data-dir=pd",
               f"--client-urls={pd_url}", f"--advertise-client-urls={pd_url}",
               f"--peer-urls={peer_url}", f"--advertise-peer-urls={peer_url}",
               f"--initial-cluster=bench={peer_url}", "--config=pd.toml")

    def healthy_pd():
        with urlopen(pd_url + "/pd/api/v1/health", timeout=1) as response:
            return json.load(response)[0]["health"]

    wait_for(healthy_pd, [pd])
    tikv = start("tikv", args.tikv, f"--pd=127.0.0.1:{pd_port}", f"--addr=127.0.0.1:{kv_port}",
                 f"--advertise-addr=127.0.0.1:{kv_port}", f"--status-addr=127.0.0.1:{kv_status}",
                 "--data-dir=tikv", "--config=tikv.toml")
    (args.out / "tidb.toml").write_text(
        "enable-telemetry = false\n[performance]\n"
        f"max-procs = {args.procs}\n"
        f"[iceberg]\nread-concurrency = {args.readers}\n"
        "[iceberg.auth-profiles.bench]\n"
        f'uri = "https://127.0.0.1:{catalog.server_port}"\n'
        f"token-file = {json.dumps(str(token_file))}\n"
    )
    tidb = start("tidb", args.tidb, "-store=tikv", f"-path=127.0.0.1:{pd_port}",
                 "-host=127.0.0.1", "-advertise-address=127.0.0.1", "-status-host=127.0.0.1",
                 f"-P={port}", f"-status={status}", "-config=tidb.toml", "-L=warn", environment={**aws_env, **({"GOMEMLIMIT": args.tidb_gomemlimit} if args.tidb_gomemlimit else {})})

    def connect():
        return pymysql.connect(host="127.0.0.1", port=port, user="root", autocommit=True,
                               connect_timeout=3, read_timeout=90, write_timeout=5)

    def healthy_tidb():
        try:
            with connect() as connection:
                return execute(connection, "SELECT 1") == ((1,),)
        except pymysql.MySQLError:
            return False

    wait_for(healthy_tidb, [pd, tikv, tidb])
    with connect() as connection:
        execute(connection, "CREATE CATALOG lake_bench USING ICEBERG OPTIONS "
                f"(URI='https://127.0.0.1:{catalog.server_port}', "
                f"DATA_ROOT='s3://{bucket}/warehouse', AUTH_PROFILE='bench')")
        execute(connection, "CREATE DATABASE app")
        execute(connection, "CREATE TABLE app.digits (n INT PRIMARY KEY)")
        execute(connection, "INSERT INTO app.digits VALUES " + ", ".join(f"({n})" for n in range(10)))
        execute(connection, "CREATE TABLE app.customers (id BIGINT PRIMARY KEY, segment BIGINT, INDEX (segment))")
        execute(connection, "CREATE TABLE app.stores (id BIGINT PRIMARY KEY, market BIGINT, INDEX (market))")
        execute(connection, "INSERT INTO app.customers SELECT id, id % 997 FROM ("
                "SELECT a.n + 10*b.n + 100*c.n + 1000*d.n + 10000*e.n AS id FROM "
                "app.digits a, app.digits b, app.digits c, app.digits d, app.digits e) AS customer_ids"
                + (f" WHERE id < {customers}" if customers != CUSTOMERS else ""))
        execute(connection, "INSERT INTO app.stores VALUES " + ", ".join(f"({n}, {n})" for n in range(STORES)))
        if execute(connection, "SELECT COUNT(*) FROM app.customers") != ((customers,),):
            raise AssertionError("incorrect TiKV customer fixture")

        def statistics_ready():
            rows = execute(connection, "SHOW STATS_META WHERE Db_name = 'app'")
            counts = {row[1]: row[5] for row in rows}
            if counts.get("customers") == customers and counts.get("stores") == STORES:
                return True
            execute(connection, "ANALYZE TABLE app.customers, app.stores")
            return False

        wait_for(statistics_ready, [pd, tikv, tidb])
    return connect, tidb.pid


def explain(connection, query, snapshot):
    plan = execute(connection, "EXPLAIN ANALYZE " + query)
    warnings = execute(connection, "SHOW WARNINGS")
    scan, = (row for row in plan if "[iceberg]" in row[0])
    if f"snapshot:{snapshot}" not in scan[-3]:
        raise AssertionError(f"Iceberg plan uses unexpected snapshot: {scan!r}")
    io = {}
    for key in ("files", "opens", "read_bytes", "readers", "data_files_opened", "data_read_bytes"):
        value = re.search(rf"\b{key}:\s*(\d+)", scan[5])
        if not value:
            raise AssertionError(f"Missing Iceberg {key} in {scan!r}")
        io[key] = int(value[1])
    return dict(plan=plan, warnings=warnings, iceberg=io, operators=operator_rows(plan))


def operator_rows(plan):
    return [dict(operator=row[0], estimated=float(row[1]), actual=int(row[2]),
                 detail=row[-3], task=row[3]) for row in plan]


def plan_shape(plan):
    # Strip volatile IDs, actual timing, and estimates, but retain child
    # positions, access objects and build/probe direction.
    return tuple((re.sub(r"_\d+", "", row[0]), row[3], row[4],
                  re.sub(r"(?<=_)\d+", "", row[-3])) for row in plan)


def usable_plan_labels(cases):
    candidates, seen = [], set()
    for label, case in cases.items():
        shape = plan_shape(case["plan"])
        eligible = label == "default" or not case["warnings"] and shape not in seen
        case["usable_candidate"] = eligible
        if eligible:
            seen.add(shape)
            candidates.append(label)
    return candidates


def plan_comparison(cases, candidates, threshold):
    if "p95_ms" not in cases["default"]:
        return dict(best_candidate=None, p95_ratio=None, meets_target=None, compared=candidates)
    best = min(candidates, key=lambda label: cases[label]["p95_ms"])
    ratio = cases["default"]["p95_ms"] / max(cases[best]["p95_ms"], 1e-9)
    return dict(best_candidate=best, p95_ratio=ratio,
                meets_target=ratio <= threshold if len(candidates) >= 2 else None, compared=candidates)


def benchmark_plans(connection, queries, variants, args, fixture, results, save):
    for name, sql in queries.items():
        expected = fixture["expected"][name]
        candidates = {"default": sql, **variants[name]}
        cases = {label: dict(sql=query, **explain(connection, query, fixture["snapshot"]))
                 for label, query in candidates.items()}
        samples = {label: [] for label in candidates}
        for label, case in cases.items():
            case["rows"] = execute(connection, candidates[label])
            if case["rows"] != (tuple(expected),):
                raise AssertionError(f"{name} {label}: result differs from Spark")
        # Record distinct, warning-free plans only. The default is always timed.
        labels = usable_plan_labels(cases)
        if not args.plan_check_only:
            for iteration in range(args.warmups + args.samples):
                offset = iteration % len(labels)
                for label in labels[offset:] + labels[:offset]:
                    elapsed, _ = timed(connection, candidates[label], expected)
                    if iteration >= args.warmups:
                        samples[label].append(elapsed)
        for label, case in cases.items():
            case.update(distribution(samples[label]) or {})
        compared = plan_comparison(cases, labels, args.plan_p95_ratio)
        results["plans"][name] = cases
        results.setdefault("plan_comparisons", {})[name] = compared
        print(name, compared, flush=True)
        save()


def mixed(connect, args, workers, query, expected, runtime_mode=None):
    timing = {}

    def start():
        timing["start"] = time.perf_counter()
        timing["end"] = timing["start"] + args.seconds

    barrier = threading.Barrier(workers + 1, action=start)

    def lake_worker():
        with connect() as connection:
            if runtime_mode is not None:
                execute(connection, f"SET tidb_iceberg_dynamic_pruning={runtime_mode}")
            barrier.wait(timeout=15)
            samples = []
            while time.perf_counter() < timing["end"]:
                samples.append(timed(connection, query, expected))
            return samples

    with connect() as point, ThreadPoolExecutor(max_workers=max(1, workers)) as pool:
        futures = [pool.submit(lake_worker) for _ in range(workers)]
        barrier.wait(timeout=15)
        point_samples, scheduled_samples = [], []
        for index in range(args.seconds * args.points_per_second):
            intended = timing["start"] + index / args.points_per_second
            time.sleep(max(0, intended - time.perf_counter()))
            if time.perf_counter() >= timing["end"]:
                break
            key = (index * 991) % CUSTOMERS
            elapsed, finished = timed(point, f"SELECT id FROM app.customers WHERE id = {key}", [key])
            point_samples.append(elapsed)
            scheduled_samples.append((finished - intended) * 1000)
        lake_samples = [sample for future in futures for sample in future.result()]
    completions = sum(end <= timing["end"] for _, end in lake_samples)
    return dict(
        point=distribution(point_samples), point_from_scheduled_time=distribution(scheduled_samples),
        point_qps=len(point_samples) / args.seconds,
        lake=distribution([duration for duration, _ in lake_samples]),
        lake_qps=completions / args.seconds, lake_completed_in_window=completions,
    )


def runtime_explain(connection, sql, snapshot):
    plan = execute(connection, "EXPLAIN " + sql)
    warnings = execute(connection, "SHOW WARNINGS")
    analyzed = execute(connection, "EXPLAIN ANALYZE " + sql)
    scan, = (row for row in analyzed if "[iceberg]" in row[0])
    if f"snapshot:{snapshot}" not in scan[-3] or "runtime partition filter for" not in scan[-3]:
        raise AssertionError(f"expected Iceberg as hash probe at snapshot {snapshot}: {scan!r}")
    stats = runtime_scan_stats(["\t".join(str(part) for part in scan)])
    peak = re.search(r"peak_arrow_bytes: (\d+)", scan[5])
    return dict(plan=plan, analyzed=analyzed, warnings=warnings,
                stats={**stats, "peak_arrow_bytes": int(peak[1])})


def monitor_rss(pid, samples, done):
    while not done.is_set():
        stat = Path(f"/proc/{pid}/status").read_text()
        match = re.search(r"^VmRSS:\s+(\d+) kB$", stat, re.MULTILINE)
        if match:
            samples.append(int(match[1]) * 1024)
        done.wait(0.05)


def runtime_benchmark(connect, tidb_pid, args, fixture, orders, results, save):
    with connect() as connection:
        execute(connection, "CREATE TABLE app.runtime_dim (id BIGINT, scenario INT, INDEX (scenario))")
        execute(connection, "INSERT INTO app.runtime_dim SELECT id, 1 FROM app.stores WHERE market=0")
        execute(connection, "INSERT INTO app.runtime_dim SELECT id, 2 FROM app.stores")
        execute(connection, "INSERT INTO app.runtime_dim SELECT id, 3 FROM app.stores")
        execute(connection, "INSERT INTO app.runtime_dim SELECT id+100,3 FROM app.customers WHERE id<5000")
        execute(connection, "ANALYZE TABLE app.runtime_dim")
        results["runtime_pruning"] = {}
        for key, scenario, reference in (("sparse", 1, "three_store"), ("dense", 2, "two_full"), ("over_budget", 3, "two_full")):
            sql = ("SELECT /*+ HASH_JOIN_BUILD(app.d) */ COUNT(*), SUM(o.id), SUM(OCTET_LENGTH(o.payload)) "
                   f"FROM {orders} AS o JOIN app.runtime_dim AS d ON o.store_id=d.id WHERE d.scenario={scenario}")
            expected = fixture["expected"][reference]
            variants = {}
            for mode in ("OFF", "ON"):
                execute(connection, f"SET tidb_iceberg_dynamic_pruning={mode}")
                variants[mode] = runtime_explain(connection, sql, fixture["snapshot"])
            if variants["OFF"]["plan"] != variants["ON"]["plan"]:
                raise AssertionError(f"{key}: the toggle changed the physical plan")
            off, on = (variants[mode]["stats"] for mode in ("OFF", "ON"))
            if key == "sparse":
                if not (on["data_files_opened"] < off["data_files_opened"] and on["data_read_bytes"] < off["data_read_bytes"]):
                    raise AssertionError((key, variants))
            elif on.get("fallback") != {"dense":"high candidate coverage", "over_budget":"build key budget"}[key]:
                raise AssertionError((key, variants))
            samples = {"OFF": [], "ON": []}
            for iteration in range(args.warmups + args.samples):
                for mode in (("ON", "OFF") if iteration % 2 else ("OFF", "ON")):
                    execute(connection, f"SET tidb_iceberg_dynamic_pruning={mode}")
                    elapsed, _ = timed(connection, sql, expected)
                    if iteration >= args.warmups:
                        samples[mode].append(elapsed)
            for mode in variants:
                variants[mode].update(distribution(samples[mode]))
            results["runtime_pruning"][key] = {"sql": sql, **variants}
            save()
            print(key, {mode: (v["stats"]["data_files_opened"], round(v["p50_ms"], 2))
                        for mode, v in variants.items()}, flush=True)
    sql = results["runtime_pruning"]["sparse"]["sql"]
    concurrent = results["runtime_pruning"]["concurrent"] = {}
    for workers in (0, 1, 4):
        concurrent[workers] = {}
        for mode in ("OFF", "ON"):
            samples, done = [], threading.Event()
            thread = threading.Thread(target=monitor_rss, args=(tidb_pid, samples, done))
            thread.start()
            try:
                concurrent[workers][mode] = mixed(connect, args, workers, sql, fixture["expected"]["three_store"], mode)
            finally:
                done.set()
                thread.join()
            concurrent[workers][mode]["sampled_tidb_rss_peak_bytes"] = max(samples, default=None)
            save()


def check_runtime_candidate_cost(connection, orders, snapshot, on_case=None):
    """Check CBO cost, correctness and I/O separately from short timing."""
    execute(connection, "CREATE TABLE app.plan_sparse (id BIGINT PRIMARY KEY, grp INT NOT NULL)")
    execute(connection, "INSERT INTO app.plan_sparse VALUES (0,1),(1,2),(2,2),(3,2)")
    execute(connection, "CREATE TABLE app.plan_dense (id BIGINT PRIMARY KEY)")
    execute(connection, "INSERT INTO app.plan_dense SELECT id FROM app.customers WHERE id<640")
    execute(connection, "CREATE TABLE app.plan_unknown (id BIGINT PRIMARY KEY, grp INT NOT NULL)")
    execute(connection, "INSERT INTO app.plan_unknown VALUES (0,1),(1,2),(2,2),(3,2)")
    execute(connection, "ANALYZE TABLE app.plan_sparse, app.plan_dense")
    reports = {}
    for scenario, dim, extra in (("sparse", "plan_sparse", "WHERE d.grp=1"),
                                 ("dense", "plan_dense", ""),
                                 ("unknown", "plan_unknown", "WHERE d.grp=1")):
        sql = (f"SELECT COUNT(*), SUM(o.id) FROM {orders} o "
               f"JOIN app.{dim} d ON o.store_id=d.id {extra}")
        modes = {}
        for mode in ("OFF", "ON"):
            execute(connection, f"SET tidb_iceberg_dynamic_pruning={mode}")
            analyzed = runtime_explain(connection, sql, snapshot)
            trace = execute(connection, "EXPLAIN FORMAT='cost_trace' " + sql)
            modes[mode] = {**analyzed, "trace": trace, "rows": execute(connection, sql)}
        reports[scenario] = modes
        if on_case is not None:
            on_case(reports)
        off, on = modes["OFF"], modes["ON"]
        # The first execution may hydrate an evicted histogram. Ignore only
        # the stats-loading annotation, not the physical tree or its filters.
        def shape(plan):
            return [tuple(re.sub(r", stats:partial\[[^]]*\]", "", str(cell))
                          for cell in line) for line in plan]
        if off["rows"] != on["rows"] or shape(off["plan"]) != shape(on["plan"]):
            raise AssertionError(f"{scenario}: ON/OFF plan or result differs")
        marker = "iceberg candidate pruning:"
        if scenario == "sparse":
            if marker not in str(on["plan"]) or on["stats"]["data_files_opened"] >= off["stats"]["data_files_opened"]:
                raise AssertionError(f"sparse: no modeled saving or no I/O improvement: {modes}")
        elif marker in str(on["plan"]):
            raise AssertionError(f"{scenario}: cost model credited an uncertain saving")
        if scenario == "dense" and (on["stats"].get("fallback") != "high estimated partition coverage"
                                    or on["stats"].get("build_wait") != "0s"):
            raise AssertionError(f"dense: expected TiKV build to skip extra wait: {modes}")
    return reports


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("fixture", "out", "pd", "tikv", "tidb", "rustfs"):
        parser.add_argument("--" + name, required=True, type=lambda value: Path(value).resolve())
    parser.add_argument("--samples", type=int, default=12)
    parser.add_argument("--warmups", type=int, default=2)
    parser.add_argument("--seconds", type=int, default=15)
    parser.add_argument("--points-per-second", type=int, default=100)
    parser.add_argument("--readers", type=int, default=2, choices=range(1, 9))
    parser.add_argument("--procs", type=int, default=4)
    parser.add_argument("--phase", choices=("all", "plans", "mixed"), default="all")
    parser.add_argument("--case", dest="cases", action="append", choices=REPORTS,
                        help="select a report for the plan comparison, repeat to select more")
    parser.add_argument("--default-plan-only", action="store_true",
                        help="measure the unhinted plans when rerunning against an optimizer change")
    parser.add_argument("--check-runtime-candidate-cost", action="store_true", help="exercise sparse, dense and unknown-statistics CBO cases")
    parser.add_argument("--plan-check-only", action="store_true", help="capture plans and validate results without timing")
    parser.add_argument("--plan-p95-ratio", type=float, default=1.25, help="default p95 target relative to measured best plan")
    parser.add_argument("--enforce-plan-target", action="store_true", help="exit nonzero when the measured target is missed")
    parser.add_argument("--tidb-gomemlimit", help="optional Go soft heap limit for constrained test hosts")
    parser.add_argument("--runtime-pruning-ab", action="store_true", help="benchmark runtime pruning with the same SQL and physical plan")
    args = parser.parse_args()
    if min(args.samples, args.seconds, args.points_per_second, args.procs) < 1 or args.warmups < 0:
        parser.error("invalid timing or CPU options")
    if not math.isfinite(args.plan_p95_ratio) or args.plan_p95_ratio < 1:
        parser.error("invalid default-plan ratio")
    if args.enforce_plan_target and (args.plan_check_only or args.default_plan_only or args.phase == "mixed" or args.runtime_pruning_ab):
        parser.error("target enforcement requires measured candidate plans")
    fixture = json.loads((args.fixture / "fixture.json").read_text())
    orders = f"lake_bench.bench.orders FOR VERSION AS OF {fixture['snapshot']}"

    def sql(name, hint=None, order=None):
        return report_sql(name, orders, "app.customers", "app.stores", hint, order)

    selected = dict.fromkeys(args.cases or REPORTS)
    queries = {name: sql(name) for name in selected}
    variants = {}
    for name in selected:
        if args.default_plan_only:
            variants[name] = {}
        elif REPORTS[name][0]:
            variants[name] = {
                "customers_first": sql(name, order=("customers", "stores")),
                "stores_first": sql(name, order=("stores", "customers")),
            }
        else:
            variants[name] = {label: sql(name, hint) for label, hint in plan_hints(name).items()}
    args.out.mkdir(parents=True)
    results = dict(
        snapshot=fixture["snapshot"], rows=fixture["rows"], files=fixture["files"],
        spark_version=fixture["spark_version"], expected=fixture["expected"],
        environment="Loopback TLS REST Catalog, RustFS and single-node TiDB/PD/TiKV on one host",
        readers=args.readers, procs=args.procs, tidb_gomemlimit=args.tidb_gomemlimit, samples=args.samples, warmups=args.warmups,
        seconds=args.seconds, points_per_second=args.points_per_second, mixed_report=MIXED_REPORT,
        plans={}, mixed={},
    )

    def save():
        destination = args.out / "results.json"
        temporary = destination.with_suffix(".tmp")
        temporary.write_text(json.dumps(results, indent=2, default=str) + "\n")
        temporary.replace(destination)

    with ExitStack() as stack:
        connect, tidb_pid = launch_cluster(stack, args, fixture)
        with connect() as connection:
            results["tidb_version"], = execute(connection, "SELECT TIDB_VERSION()")[0]
            results["dimension_stats"] = {
                row[1]: row[5] for row in execute(connection, "SHOW STATS_META WHERE Db_name = 'app'")
            }
            save()
            if not args.runtime_pruning_ab and args.phase in ("all", "plans"):
                benchmark_plans(connection, queries, variants, args, fixture, results, save)
            if args.check_runtime_candidate_cost:
                def save_runtime_case(data):
                    results["runtime_candidate_cost"] = data
                    save()
                check_runtime_candidate_cost(connection, orders, fixture["snapshot"], save_runtime_case)
            if not args.runtime_pruning_ab and args.phase in ("all", "mixed"):
                query, expected = sql(MIXED_REPORT), fixture["expected"][MIXED_REPORT]
                timed(connection, query, expected)
                for workers in (0, 1, 4):
                    result = mixed(connect, args, workers, query, expected)
                    results["mixed"][workers] = result
                    print(f"mixed {workers}: {result['point']['p95_ms']:.2f} ms point p95, "
                          f"{result['lake_qps']:.2f} lake queries/s", flush=True)
                    save()
        if args.runtime_pruning_ab:
            runtime_benchmark(connect, tidb_pid, args, fixture, orders, results, save)
    if args.enforce_plan_target:
        failures = [name for name, comparison in results["plan_comparisons"].items()
                    if comparison["meets_target"] is not True or len(comparison["compared"]) < 2]
        if failures:
            raise SystemExit(f"Default plan target was not demonstrated: {', '.join(failures)}; see results.json")
    print(f"PASS: every SQL result matched Spark. {args.out / 'results.json'}", flush=True)


if __name__ == "__main__":
    main()
