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

"""Exercise two authenticated Iceberg Catalogs on a temporary TiDB/TiKV cluster."""

import argparse
import contextlib
from datetime import datetime, timezone
from contextlib import closing
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import queue
import re
import secrets
import socket
import ssl
import subprocess
import tempfile
import threading
import time
from urllib.parse import unquote, urlsplit
from urllib.request import urlopen


def free_ports(count):
    with contextlib.ExitStack() as stack:
        listeners = [stack.enter_context(socket.socket()) for _ in range(count)]
        for listener in listeners:
            listener.bind(("127.0.0.1", 0))
        return [listener.getsockname()[1] for listener in listeners]


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def wait_for(probe, processes):
    deadline = time.monotonic() + 90
    while time.monotonic() < deadline:
        for process in processes:
            if process.poll() is not None:
                raise RuntimeError(f"{Path(process.args[0]).name} exited with {process.returncode}")
        try:
            if probe():
                return
        except (OSError, subprocess.TimeoutExpired, ValueError):
            pass
        time.sleep(0.25)
    raise RuntimeError("timed out waiting for the local cluster")


def load_catalog_response(store, location, case):
    uri = urlsplit(location)
    with closing(store.get_object(Bucket=uri.netloc, Key=uri.path.lstrip("/"))["Body"]) as body:
        metadata = json.load(body)
    if metadata["current-snapshot-id"] != case["snapshot"]:
        raise ValueError(f"metadata snapshot does not match fixture case {case['name']}")
    return {"metadata-location": location, "metadata": metadata}


def replace_token(path, token):
    replacement = path.with_suffix(".next")
    fd = os.open(replacement, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as stream:
        stream.write(token + "\n")
    replacement.replace(path)


def read_query_results(client, output, statement):
    marker = "__iceberg_smoke_query_end__"
    client.stdin.write(f"{statement};\nSELECT '{marker}';\n")
    client.stdin.flush()
    rows = []
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        try:
            line = output.get(timeout=max(0, deadline - time.monotonic()))
        except queue.Empty:
            break
        if line is None:
            raise RuntimeError("MySQL client exited while running SQL")
        if line == marker:
            return rows
        rows.append(line)
    raise RuntimeError("timed out waiting for MySQL query results")


def check_results(client, output, statement, expected):
    actual = read_query_results(client, output, statement)
    if actual != expected:
        raise RuntimeError(f"{statement}: expected {expected!r}, got {actual!r}")


def snapshot_rows(metadata):
    snapshots = sorted(
        metadata.get("snapshots", []),
        key=lambda snapshot: (snapshot["timestamp-ms"], snapshot["snapshot-id"]),
        reverse=True,
    )
    rows = []
    for snapshot in snapshots:
        millis = snapshot["timestamp-ms"]
        committed_at = datetime.fromtimestamp(millis // 1000, timezone.utc)
        timestamp = committed_at.strftime("%Y-%m-%d %H:%M:%S") + f".{millis % 1000:03d}"
        operation = snapshot.get("summary", {}).get("operation", "NULL")
        current = int(snapshot["snapshot-id"] == metadata["current-snapshot-id"])
        rows.append(f'{snapshot["snapshot-id"]}\t{timestamp}\t{operation}\t{current}')
    return rows


def check_partition_pruning(client, output, case):
    table = "reporting.exports." + case["name"]
    select = f"SELECT {', '.join(case['columns'])} FROM {table}"
    filtered = f"{select} WHERE {case['where']}"
    expected = sorted(case["rows"], key=lambda row: int(row[0]))
    check_results(client, output, filtered + " ORDER BY id", ["\t".join(row) for row in expected])
    plans = []
    for statement in (select, filtered):
        plan = "\n".join(read_query_results(client, output, "EXPLAIN ANALYZE " + statement))
        stats = re.search(r"iceberg: \{[^\n]*?files: (\d+), opens: (\d+),", plan)
        if stats is None:
            raise RuntimeError(f"{statement}: missing Iceberg scan statistics: {plan}")
        plans.append(tuple(map(int, stats.groups())))
    (full_files, full_opens), (files, opens) = plans
    if files != case["planned_files"] or files >= full_files or opens >= full_opens:
        raise RuntimeError(f"{filtered}: expected {case['planned_files']} files and fewer opens, got {plans}")
    print(f"{case['name']}: scan tasks {full_files} -> {files}, file opens {full_opens} -> {opens}")


class ReadTrace:
    """Count actual TiDB S3 HTTP requests on loopback, without logging headers."""

    def __init__(self, stack, upstream_port):
        self.requests = []
        self.lock = threading.Lock()
        # Test oracle only: private immutable loopback objects, no credentials
        # in keys or traces. Never used by the database outside this runner.
        self.cache_mode = None
        self.cache = {}
        self.footer_starts = {}
        self.cache_bytes = 0
        trace = self

        class Proxy(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_GET(self):
                self.relay()

            def do_HEAD(self):
                self.relay()

            def relay(self):
                object_name = urlsplit(self.path).path
                byte_range = self.headers.get("Range")
                key = (object_name, byte_range)
                with trace.lock:
                    cached = trace.cache.get(key) if trace.cache_mode else None
                if cached is not None and self.command == "GET":
                    status, headers, body = cached
                    self.respond(status, headers)
                    self.wfile.write(body)
                    with trace.lock:
                        trace.requests.append(dict(method="GET", object=object_name, byte_range=byte_range,
                                                   size=len(body), status=status, from_cache=True))
                    return
                upstream = HTTPConnection("127.0.0.1", upstream_port, timeout=20)
                try:
                    upstream.request(self.command, self.path, headers=dict(self.headers.items()))
                    response = upstream.getresponse()
                    headers = response.getheaders()
                    cacheable = (self.command == "GET" and response.status in (200, 206)
                                 and self.metadata_candidate(object_name, byte_range, headers))
                    self.respond(response.status, headers)
                    size = 0
                    parts = []
                    if self.command == "GET":
                        while data := response.read(65536):
                            self.wfile.write(data)
                            size += len(data)
                            if cacheable:
                                parts.append(data)
                    with trace.lock:
                        if cacheable and size <= (2 << 20) - trace.cache_bytes and key not in trace.cache:
                            body = b"".join(parts)
                            trace.cache[key] = (response.status, headers, body)
                            match = re.fullmatch(r"bytes (\d+)-(\d+)/(\d+)", response.getheader("Content-Range", ""))
                            if trace.cache_mode == "footer" and match and len(body) == 8 and body[4:] == b"PAR1":
                                trace.footer_starts[object_name] = int(match[3]) - 8 - int.from_bytes(body[:4], "little")
                            trace.cache_bytes += size
                        trace.requests.append(dict(method=self.command, object=object_name, byte_range=byte_range,
                                                   size=size, status=response.status, from_cache=False))
                except (ConnectionError, TimeoutError):
                    self.close_connection = True
                finally:
                    upstream.close()

            def metadata_candidate(self, object_name, byte_range, headers):
                if trace.cache_mode == "manifest":
                    return object_name.endswith(".avro")
                if trace.cache_mode != "footer" or not object_name.endswith(".parquet") or byte_range is None:
                    return False
                header = next((value for key,value in headers if key.lower()=="content-range"), "")
                match = re.fullmatch(r"bytes (\d+)-(\d+)/(\d+)", header)
                if not match:
                    return False
                start, end, size = map(int, match.groups())
                if start == size - 8 and end == size - 1:
                    return True
                with trace.lock:
                    footer_start = trace.footer_starts.get(object_name)
                return footer_start is not None and footer_start > 0 and start >= footer_start

            def respond(self, status, headers):
                self.send_response(status)
                for key,value in headers:
                    if key.lower() not in ("transfer-encoding", "connection"):
                        self.send_header(key,value)
                self.send_header("Connection", "close")
                self.end_headers()

            def log_message(self, *_):
                pass

        http = stack.enter_context(ThreadingHTTPServer(("127.0.0.1", 0), Proxy))
        threading.Thread(target=http.serve_forever, daemon=True).start()
        stack.callback(http.shutdown)
        self.endpoint = f"http://127.0.0.1:{http.server_port}"

    def reset_cache(self, mode=None):
        with self.lock:
            self.cache_mode = mode
            self.cache.clear()
            self.footer_starts.clear()
            self.cache_bytes = 0

    def mark(self):
        with self.lock:
            return len(self.requests)

    def since(self, start):
        with self.lock:
            return self.requests[start:].copy()


def runtime_scan_stats(plan):
    scan, = (line for line in plan if "[iceberg]" in line and "iceberg: {" in line)
    result = {}
    for name in ("files", "opens", "read_bytes", "data_files_opened", "data_read_bytes", "matched_partitions", "dropped_tasks",
                 "manifest_list_opens", "manifest_opens", "manifest_bytes", "footer_reads", "footer_bytes",
                 "footer_profiled_files", "row_groups_total", "row_groups_touched", "footer_cache_hits"):
        value = re.search(rf"\b{name}: (\d+)", scan)
        if value:
            result[name] = int(value[1])
    build_keys = re.search(r"\bbuild_keys: (>?\d+)(?=\s*[,}])", scan)
    if build_keys:
        count = build_keys[1]
        result["build_keys"] = count if count.startswith(">") else int(count)
    for name in ("runtime_pruning", "fallback", "build_wait", "runtime_stage", "runtime_row_group_filter"):
        value = re.search(rf"\b{name}: ([^,}}]+)", scan)
        if value:
            result[name] = value[1]
    return result


def check_runtime_cases(client, output, runtime_cases, output_dir, trace=None):
    results = {}
    for case in runtime_cases:
        name = case["name"]
        reference = case.get("reference", "unfiltered SQL semantics" if case.get("fallback") else "Spark")
        check_results(client, output, f"SET time_zone='{case['zone']}'", [])
        check_results(client, output, "DROP TABLE IF EXISTS test.runtime_dim", [])
        check_results(client, output, f"CREATE TABLE test.runtime_dim(k {case['sql_type']}, grp INT)", [])
        check_results(client, output, f"INSERT INTO test.runtime_dim VALUES {case['values_sql']}", [])
        qualification = ""
        if case["sql_type"].startswith("VARBINARY"):
            qualification = " COLLATE binary"
        statement = (
            f"SELECT /*+ HASH_JOIN_BUILD(test.d) */ o.id FROM reporting.exports.{name} "
            f"FOR VERSION AS OF {case['snapshot']} AS o JOIN test.runtime_dim d "
            f"ON o.{case['key']}=d.k{qualification} WHERE d.grp=1"
        )
        result = {}
        for mode in ("OFF", "ON"):
            check_results(client, output, f"SET tidb_iceberg_dynamic_pruning={mode}", [])
            rows = read_query_results(client, output, statement)
            if sorted(rows) != case["rows"]:
                raise RuntimeError(f"{name} {mode}: JOIN multiset {sorted(rows)} != {reference} {case['rows']}")
            plan = read_query_results(client, output, "EXPLAIN " + statement)
            marker = trace.mark() if trace is not None else None
            analyzed = read_query_results(client, output, "EXPLAIN ANALYZE " + statement)
            requests = trace.since(marker) if trace is not None else []
            probe = [line.split("\t")[2] for line in analyzed if "(Probe)" in line.split("\t")[0]]
            entry = dict(plan=plan, analyzed=analyzed, stats=runtime_scan_stats(analyzed), rows=rows,
                         iceberg_join_probe_rows=int(probe[0]) if len(probe) == 1 and probe[0].isdigit() else None,
                         storage_requests=requests)
            result[mode] = entry
        opens = [result[mode]["stats"]["data_files_opened"] for mode in ("OFF", "ON")]
        fallback = case.get("fallback")
        on_stats = result["ON"]["stats"]
        if fallback == "ineligible":
            if "runtime_pruning" in on_stats:
                raise RuntimeError(f"{name}: unsafe comparison was eligible")
        elif fallback and on_stats.get("fallback") != fallback:
            raise RuntimeError(f"{name}: expected {fallback!r}, got {on_stats!r}")
        # A latency-sensitive optimizer manifest sample may miss its budget
        # in one EXPLAIN. Ignore only estimate text, not tree, conditions, or
        # build/probe direction. Both complete plans remain in the evidence.
        def physical_shape(plan):
            return [tuple(columns[:1] + columns[2:-1] + [re.sub(r", estimate:.*$", "", columns[-1])])
                    for columns in (row.split("\t") for row in plan)]
        if physical_shape(result["OFF"]["plan"]) != physical_shape(result["ON"]["plan"]):
            raise RuntimeError(f"{name}: enabling runtime pruning changed the physical plan")
        if opens != case["opens"]:
            raise RuntimeError(f"{name}: expected file opens {case['opens']}, got {opens}: {result}")
        if name == "runtime_m2_rowgroups":
            off_stats = result["OFF"]["stats"]
            if (on_stats.get("runtime_row_group_filter") != "true"
                    or on_stats["footer_profiled_files"] != on_stats["data_files_opened"]
                    or off_stats["footer_profiled_files"] != off_stats["data_files_opened"]
                    or on_stats["row_groups_touched"] >= off_stats["row_groups_touched"]
                    or on_stats["data_read_bytes"] >= off_stats["data_read_bytes"]):
                raise RuntimeError(f"{name}: expected the same files but fewer row-group ranges and bytes: {off_stats} -> {on_stats}")
        if name == "runtime_m2_metrics":
            off_stats = result["OFF"]["stats"]
            if on_stats.get("runtime_stage") != "file metrics" or on_stats["data_read_bytes"] >= off_stats["data_read_bytes"]:
                raise RuntimeError(f"{name}: expected non-partition file metrics to reduce I/O")
        if planned := case.get("manifest_opens"):
            metrics = [result[mode]["stats"] for mode in ("OFF", "ON")]
            # This case has neither delete files nor other file opens:
            # the difference is manifest lists + data manifest reads.
            # Cross-check explicit classification against the independent
            # probe's known object counts for this fixture.
            manifests = [m.get("manifest_opens", m["opens"] - m["data_files_opened"] - 1) for m in metrics]
            if all("manifest_opens" in m for m in metrics):
                if manifests != [m["opens"] - m["data_files_opened"] - 1 for m in metrics]:
                    raise RuntimeError(f"{name}: manifest counter does not reconcile")
            if manifests != planned or on_stats.get("runtime_stage") != "manifest planning":
                raise RuntimeError(f"{name}: wanted data-manifest opens {planned}, got {manifests}")
            if trace is not None:
                for mode, data in result.items():
                    gets = [r for r in data["storage_requests"] if r["method"] == "GET" and 200 <= r["status"] < 300]
                    paths = {r["object"] for r in gets if r["object"].endswith(".parquet")}
                    if len(paths) != data["stats"]["data_files_opened"] or not any(r["byte_range"] for r in gets):
                        raise RuntimeError(f"{name} {mode}: independent GET/Range trace disagrees with data-file count")
            print(f"{name}: data-manifest opens {manifests[0]} -> {manifests[1]}", flush=True)
        if case.get("profile_exact_buckets"):
            # Counterfactual reference only: the join still uses its full
            # key set. This explicit bucket test models a projected exact
            # filter, not a Bloom implementation or production rewrite.
            profile = read_query_results(client, output, "EXPLAIN ANALYZE " + statement)
            result["profile"] = dict(actual_fallback=runtime_scan_stats(profile), expected_bucket_coverage=1,
                                     total_buckets=8, exact_bitmap_bits=8,
                                     note="Bucket projection verified by the Iceberg Java writer; no Bloom enabled")
        results[name] = result
        (output_dir / "runtime-results.json").write_text(json.dumps(results, ensure_ascii=False, indent=2) + "\n")
        print(f"{name}: actual data files opened {opens[0]} -> {opens[1]}, matches {reference}", flush=True)
    check_results(client, output, "SET time_zone='+00:00'", [])


def profile_metadata(client, output, runtime_cases, output_dir, trace):
    """Measure no-store-cold claims: cold means empty experimental proxy cache."""
    if trace is None:
        raise ValueError("metadata profile requires --trace-object-reads")
    by_name = {c["name"]: c for c in runtime_cases}
    report = {}
    for name in ("runtime_manifests", "runtime_m2_rowgroups", "runtime_date_old"):
        if name not in by_name:
            continue
        snapshot = by_name[name]["snapshot"]
        sql = f"SELECT SUM(id) FROM reporting.exports.{name} FOR VERSION AS OF {snapshot}"
        expected = read_query_results(client, output, sql)
        modes = {}
        for mode in (None, "manifest", "footer"):
            trace.reset_cache(mode)
            samples = []
            for index in range(5):
                stamp = trace.mark()
                started = time.perf_counter()
                plan = read_query_results(client, output, "EXPLAIN ANALYZE " + sql)
                elapsed = (time.perf_counter()-started)*1000
                stats = runtime_scan_stats(plan)
                scan = next(row for row in plan if "[iceberg]" in row and "iceberg: {" in row)
                times = dict(re.findall(r"(plan_time|footer_time): ([^,}]+)",scan))
                requests = trace.since(stamp)
                cached = [request for request in requests if request["from_cache"]]
                if index == 0 and cached and not any(r["from_cache"] is False for r in requests):
                    raise RuntimeError("empty proxy cache did not contact RustFS")
                samples.append(dict(sample=index+1, elapsed_ms=elapsed, plan=plan, stats=stats, times=times,
                                    cached_requests=len(cached), upstream_requests=len(requests)-len(cached),
                                    requests=requests))
            check_results(client, output, sql, expected)
            modes[mode or "off"] = samples
        trace.reset_cache()
        report[name] = dict(sql=sql, snapshot=snapshot, rows=expected, modes=modes)
    (output_dir/"metadata-profile.json").write_text(json.dumps(report,indent=2)+"\n")
    print("Captured cold/warm manifest and footer profiles with isolated proxy controls",flush=True)


def check_footer_cache(client, output, trace, output_dir):
    if trace is None:
        raise ValueError("footer cache test requires trace")
    query = "SELECT SUM(id) FROM reporting.exports.runtime_manifests"
    plans=[]
    for i in range(2):
        stamp=trace.mark()
        plan=read_query_results(client, output, "EXPLAIN ANALYZE " + query)
        plans.append(dict(stats=runtime_scan_stats(plan), requests=trace.since(stamp), plan=plan))
    cold,warm=plans
    if (cold["stats"].get("footer_cache_hits") != 0 or warm["stats"].get("footer_cache_hits",0) <= 0
            or len(warm["requests"]) >= len(cold["requests"])):
        raise RuntimeError(f"footer cache must avoid authenticated data-range requests on repeat: {plans}")
    check_results(client, output, query, ["66"])
    check_results(client, output, "CREATE USER 'footer_reader'@'%'", [])
    check_results(client, output, "GRANT SELECT ON reporting.exports.runtime_manifests TO 'footer_reader'@'%'", [])
    for phase in ("granted", "revoked"):
        if phase == "revoked":
            check_results(client, output, "REVOKE SELECT ON reporting.exports.runtime_manifests FROM 'footer_reader'@'%'", [])
        stamp=trace.mark()
        probe=subprocess.run(trace.mysql + ["-u", "footer_reader", "-e", query],
                             capture_output=True,text=True,timeout=15)
        if phase == "granted":
            if probe.returncode != 0 or probe.stdout.strip() != "66":
                raise RuntimeError("granted footer-reader query did not return expected rows")
        elif probe.returncode == 0 or "1142" not in probe.stderr or trace.since(stamp):
            raise RuntimeError("revoked footer-reader query reached storage or returned rows")
    (output_dir/"footer-cache-live.json").write_text(json.dumps(plans,indent=2)+"\n")
    print(f"TiDB footer cache: actual storage requests {len(cold['requests'])} -> {len(warm['requests'])}",flush=True)


def check_optimizer_gate(client, output, runtime_cases, output_dir):
    if not runtime_cases:
        return
    by_name = {case["name"]: case for case in runtime_cases}
    names = ("runtime_int_bucket", "runtime_date_old")
    if not all(name in by_name for name in names):
        return
    # Small, analyzed dimensions (not pseudo stats). Native tables have no
    # index on the join key so any eligible unhinted path is a hash join.
    check_results(client, output, "CREATE TABLE test.runtime_cost (k INT, grp INT)", [])
    check_results(client, output, "INSERT INTO test.runtime_cost VALUES " + ",".join(
        ["(8,1)"] + [f"({key},2)" for key in range(700)]), [])
    check_results(client, output, "ANALYZE TABLE test.runtime_cost", [])
    sparse = ("SELECT o.id FROM reporting.exports.runtime_int_bucket o "
              "JOIN test.runtime_cost d ON o.customer_id=d.k WHERE d.grp=1 ORDER BY o.id")
    check_results(client, output, sparse, ["1", "4"])
    sparse_plan = read_query_results(client, output, "EXPLAIN ANALYZE " + sparse)
    # The build side is chosen by the optimizer; this is specifically testing
    # a cost gate, not imposing a JOIN orientation to get a result.
    sparse_stats = runtime_scan_stats(sparse_plan)
    if sparse_stats.get("runtime_pruning") != "applied" or sparse_stats["data_files_opened"] != 2:
        raise RuntimeError(f"unhinted sparse JOIN did not prune: {sparse_plan}")

    if "runtime_cost_probe" not in by_name:
        return
    # 640 actual TiKV build rows versus a single small Iceberg candidate
    # containing 4096 rows: keep the same unhinted HashJoin orientation but
    # reject the extra wait. Analyze the native table so the estimate is real.
    check_results(client, output, "CREATE TABLE test.runtime_cost_dense (k INT)", [])
    check_results(client, output, "INSERT INTO test.runtime_cost_dense VALUES " + ",".join(
        f"({key})" for key in range(640)), [])
    check_results(client, output, "ANALYZE TABLE test.runtime_cost_dense", [])
    dense = ("SELECT COUNT(*), SUM(o.id) FROM reporting.exports.runtime_cost_probe o "
             "JOIN test.runtime_cost_dense d ON o.k=d.k")
    measured = {}
    for mode in ("OFF", "ON"):
        check_results(client, output, f"SET tidb_iceberg_dynamic_pruning={mode}", [])
        check_results(client, output, dense, ["4096\t8386560"])
        plan = read_query_results(client, output, "EXPLAIN " + dense)
        analyzed = read_query_results(client, output, "EXPLAIN ANALYZE " + dense)
        measured[mode] = dict(plan=plan, analyzed=analyzed, stats=runtime_scan_stats(analyzed))
    dense_stats = measured["ON"]["stats"]
    off_plan, on_plan = (measured[mode]["plan"] for mode in ("OFF", "ON"))
    if (on_plan != off_plan or not any("TableReader_" in line and "(Build)" in line for line in on_plan)
            or not any("runtime partition filter for k from HashJoin(Build)" in line for line in on_plan)
            or any("[iceberg](Build)" in line for line in on_plan)
            or dense_stats["data_files_opened"] != 1 or dense_stats.get("build_wait") != "0s"
            or dense_stats.get("fallback") != "small candidate scan"):
        raise RuntimeError(f"unhinted low-benefit JOIN did not take the cost fallback: {measured}")
    (output_dir / "optimizer-results.json").write_text(json.dumps(
        dict(sparse=sparse_plan, dense=measured), indent=2) + "\n")
    print(f"unhinted optimizer: sparse={sparse_stats}, dense={dense_stats}", flush=True)
    check_results(client, output, "SET tidb_iceberg_dynamic_pruning=ON", [])


def exercise_mysql(stack, command, logs, cases, responses, publish, uri, secondary_uri, root, pruning_cases,
                   runtime_cases, output_dir, compare_config=None, trace=None, profile=False, footer_cache=False):
    # Keep one connection so both EXECUTEs use the same server-side prepared statement.
    client = stack.enter_context(subprocess.Popen(
        command + ["--unbuffered"], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
        stderr=logs, text=True,
    ))
    output = queue.Queue()

    def collect_output():
        for line in client.stdout:
            output.put(line.rstrip("\n"))
        output.put(None)

    reader = threading.Thread(target=collect_output, daemon=True)
    reader.start()
    stack.callback(reader.join)
    stack.callback(stop, client)
    check_results(client, output, "CREATE CATALOG reporting USING ICEBERG OPTIONS "
                  f"(URI='{uri}', DATA_ROOT='{root}', AUTH_PROFILE='reporting')", [])
    check_results(client, output, "CREATE CATALOG secondary USING ICEBERG OPTIONS "
                  f"(URI='{secondary_uri}', DATA_ROOT='{root}', AUTH_PROFILE='secondary')", [])
    check_results(client, output, "CREATE TABLE test.native_orders (id BIGINT PRIMARY KEY)", [])
    check_results(client, output, "INSERT INTO test.native_orders VALUES (2), (3), (99)", [])
    check_results(client, output, "SHOW DATABASES IN reporting", ["checks", "exports"])
    check_results(client, output, "SHOW TABLES FROM reporting.checks", ["v1", "v2_pos"])
    check_results(client, output, "SHOW TABLES FROM reporting.exports",
                  sorted(["v2_eq", *pruning_cases, *(case["name"] for case in runtime_cases)]))
    check_results(
        client, output,
        "SELECT a.id FROM reporting.checks.v1 a JOIN reporting.checks.v2_pos b ON a.id = b.id "
        "JOIN test.native_orders n ON a.id = n.id ORDER BY a.id",
        ["2", "3"],
    )
    check_results(client, output, "SELECT id FROM reporting.exports.v2_eq ORDER BY id", ["11", "13"])
    check_results(
        client, output,
        "SELECT a.id, a.category, b.category, n.id FROM reporting.checks.v2_pos a "
        "JOIN secondary.checks.v2_pos b ON a.id=b.id "
        "JOIN test.native_orders n ON a.id=n.id ORDER BY a.id",
        ["2\tred\tNULL\t2", "3\tblue\tblue\t3"],
    )
    check_results(client, output, "CREATE USER 'catalog_reader'@'%'", [])
    check_results(client, output, "GRANT SELECT ON reporting.checks.v2_pos TO 'catalog_reader'@'%'", [])
    reader_command = command + ["--user=catalog_reader"]
    reader = subprocess.run(
        reader_command + ["-e", "SHOW TABLES FROM reporting.checks; SELECT COUNT(*) FROM reporting.checks.v2_pos"],
        check=True, capture_output=True, text=True, timeout=30,
    )
    if reader.stdout.splitlines() != ["v2_pos", "4"]:
        raise RuntimeError(f"unexpected Catalog visibility or rows for the reader: {reader.stdout!r}")
    other = subprocess.run(reader_command + ["-e", "SELECT COUNT(*) FROM secondary.checks.v2_pos"],
                           capture_output=True, text=True, timeout=30)
    if other.returncode == 0 or "1142" not in other.stderr:
        raise RuntimeError("a grant must not allow access to the same name in a second Catalog")
    check_results(client, output, "REVOKE SELECT ON reporting.checks.v2_pos FROM 'catalog_reader'@'%'", [])
    denied = subprocess.run(
        reader_command + ["-e", "SELECT COUNT(*) FROM reporting.checks.v2_pos"],
        capture_output=True, text=True, timeout=30,
    )
    if denied.returncode == 0 or "1142" not in denied.stderr:
        raise RuntimeError(f"unexpected Catalog query after revocation: {denied.stderr!r}")

    check_results(
        client, output,
        "SELECT id, category FROM reporting.checks.v2_pos ORDER BY id",
        ["\t".join(row) for row in cases[0]["rows"]],
    )
    check_results(
        client, output,
        "SELECT o.id FROM reporting.checks.v2_pos o JOIN test.native_orders n ON o.id = n.id ORDER BY o.id",
        ["2", "3"],
    )
    check_results(client, output, "SELECT COUNT(*) FROM reporting.checks.v2_pos WHERE category = 'blue'", ["2"])
    check_results(
        client, output,
        "PREPARE orders FROM 'SELECT id FROM reporting.checks.v2_pos WHERE id >= ? ORDER BY id'",
        [],
    )
    check_results(client, output, "SET @min_id = 2", [])
    check_results(
        client, output, "EXECUTE orders USING @min_id",
        [row[0] for row in cases[0]["rows"] if int(row[0]) >= 2],
    )
    show = "SHOW SNAPSHOTS FROM reporting.checks.v2_pos"
    check_results(client, output, show, snapshot_rows(responses[0]["metadata"]))
    publish()
    check_results(client, output, show, snapshot_rows(responses[1]["metadata"]))
    check_results(client, output, "SELECT id FROM reporting.checks.v2_pos ORDER BY id", ["1", "3", "4"])
    check_results(client, output, "SELECT id FROM secondary.checks.v2_pos ORDER BY id", ["1", "2", "3"])
    for case in cases:
        historical = (
            "SELECT id, category FROM reporting.checks.v2_pos "
            f'FOR VERSION AS OF {case["snapshot"]} ORDER BY id'
        )
        check_results(client, output, historical, ["\t".join(row) for row in case["rows"]])
    previous_ms = responses[0]["metadata"]["snapshot-log"][-1]["timestamp-ms"]
    seconds, fraction = divmod(previous_ms, 1000)
    previous_time = datetime.fromtimestamp(seconds, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    historical_table = f"reporting.checks.v2_pos FOR TIMESTAMP AS OF '{previous_time}.{fraction:03d}Z'"
    check_results(client, output, f"SELECT id, category FROM {historical_table} ORDER BY id",
                  ["\t".join(row) for row in cases[0]["rows"]])
    check_results(client, output,
                  f"SELECT o.id FROM {historical_table} o JOIN test.native_orders n ON o.id=n.id ORDER BY o.id",
                  ["2", "3"])
    check_results(
        client, output, "EXECUTE orders USING @min_id",
        [row[0] for row in cases[1]["rows"] if int(row[0]) >= 2],
    )
    check_results(client, output, "SELECT @@last_plan_from_cache", ["0"])
    check_results(client, output, "DEALLOCATE PREPARE orders", [])
    for case in pruning_cases.values():
        check_partition_pruning(client, output, case)
    if "truncate_range_after_partition_evolution" in pruning_cases:
        check_results(
            client, output,
            "PREPARE truncate_range FROM 'SELECT id FROM reporting.exports.truncate_range_after_partition_evolution "
            "WHERE -1 <= amount AND amount < ? ORDER BY id'",
            [],
        )
        check_results(client, output, "SET @truncate_max = 5", [])
        check_results(client, output, "EXECUTE truncate_range USING @truncate_max", ["3", "4", "5", "8", "10"])
        check_results(client, output, "DEALLOCATE PREPARE truncate_range", [])
        check_results(
            client, output,
            "SELECT o.id FROM reporting.exports.truncate_range_after_partition_evolution o "
            "JOIN test.native_orders n ON o.id = n.id WHERE -1 <= o.amount AND o.amount < 5",
            ["3"],
        )

    if footer_cache:
        check_footer_cache(client, output, trace, output_dir)
    check_runtime_cases(client, output, runtime_cases, output_dir, trace)
    check_optimizer_gate(client, output, runtime_cases, output_dir)
    if profile:
        profile_metadata(client, output, runtime_cases, output_dir, trace)
    if compare_config is not None:
        from oceanbase_join_compare import CASES, collect
        fixtures = {case["name"]: case for case in runtime_cases}
        for name in CASES:
            dim = f"test.dim_{name}"
            case = fixtures[name]
            check_results(client, output, f"CREATE TABLE {dim} (k {case['sql_type']}, grp INT)", [])
            check_results(client, output, f"INSERT INTO {dim} VALUES {case['values_sql']}", [])
            compare_config["cases"][name]["dimension"] = dim
        collect("tidb", compare_config, fixtures, list(CASES), output_dir, compare_config["full_rows"])
        print("TiDB side of the OceanBase comparison: full, static and JOIN-only controls match Spark", flush=True)

def run(args, output_dir):
    cases_by_name = {case["name"]: case for case in json.loads((args.fixture_dir / "cases.json").read_text())}
    cases = [cases_by_name[name] for name in ("v2_pinned_before_delete", "v2_position_delete")]
    runtime_manifest = args.fixture_dir / "runtime-cases.json"
    runtime_cases = json.loads(runtime_manifest.read_text()) if runtime_manifest.is_file() else []
    runtime_names = {c["name"] for c in runtime_cases}
    import boto3
    from botocore.config import Config
    from botocore.exceptions import BotoCoreError, ClientError

    staged = json.loads((args.fixture_dir / "smoke-s3.json").read_text())
    pruning_cases = {
        name: cases_by_name[name] for name in staged["metadata"]
        if cases_by_name[name]["planned_files"] is not None
    }
    warehouse = staged["root"]
    responses = {}
    token_file = output_dir / "catalog-token"
    catalog_state = ("iceberg-smoke-first-token", "v2_pinned_before_delete")
    replace_token(token_file, catalog_state[0])

    def publish():
        nonlocal catalog_state
        catalog_state = ("iceberg-smoke-rotated-token", "v2_position_delete")
        replace_token(token_file, catalog_state[0])

    class CatalogHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            token, response = catalog_state
            if self.headers.get("Authorization") != "Bearer " + token:
                self.send_error(401)
                return
            route = urlsplit(self.path).path
            if route == "/catalog/v1/config":
                body = {"defaults": {}, "overrides": {}}
            elif route == "/catalog/v1/namespaces":
                body = {"namespaces": [["checks"], ["exports"]]}
            elif route == "/catalog/v1/namespaces/checks/tables":
                body = {"identifiers": [{"namespace": ["checks"], "name": name} for name in ("v1", "v2_pos")]}
            elif route == "/catalog/v1/namespaces/exports/tables":
                body = {"identifiers": [
                    {"namespace": ["exports"], "name": name} for name in ["v2_eq", *pruning_cases, *sorted(runtime_names)]
                ]}
            elif route == "/catalog/v1/namespaces/checks/tables/v2_pos":
                body = responses["v1_current" if self.server.secondary else response]
            elif route == "/catalog/v1/namespaces/checks/tables/v1":
                body = responses["v1_current"]
            elif route == "/catalog/v1/namespaces/exports/tables/v2_eq":
                body = responses["v2_equality_delete"]
            elif (name := route.removeprefix("/catalog/v1/namespaces/exports/tables/")) in pruning_cases.keys() | runtime_names:
                body = responses[name]
            else:
                self.send_error(404)
                return
            encoded = json.dumps(body).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def log_message(self, *_):
            pass

    cert, key = output_dir / "cert.pem", output_dir / "key.pem"
    subprocess.run(
        ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
         "-subj", "/CN=127.0.0.1", "-addext", "subjectAltName=IP:127.0.0.1",
         "-keyout", str(key), "-out", str(cert)],
        check=True, capture_output=True,
    )
    with contextlib.ExitStack() as stack:
        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls.load_cert_chain(cert, key)

        def start_catalog(secondary):
            catalog = stack.enter_context(ThreadingHTTPServer(("127.0.0.1", 0), CatalogHandler))
            catalog.secondary = secondary
            catalog.socket = tls.wrap_socket(catalog.socket, server_side=True)
            threading.Thread(target=catalog.serve_forever, daemon=True).start()
            stack.callback(catalog.shutdown)
            return f"https://127.0.0.1:{catalog.server_port}/catalog"

        catalog_url = start_catalog(False)
        secondary_url = start_catalog(True)
        (output_dir / "tidb.toml").write_text(
            "enable-telemetry = false\n"
            f"[iceberg]\nfooter-cache = {str(args.footer_cache).lower()}\n"
            "[iceberg.auth-profiles.reporting]\n"
            f"uri = {json.dumps(catalog_url)}\n"
            f"token-file = {json.dumps(str(token_file))}\n"
            "[iceberg.auth-profiles.secondary]\n"
            f"uri = {json.dumps(secondary_url)}\n"
            f"token-file = {json.dumps(str(token_file))}\n"
        )
        (output_dir / "pd.toml").write_text("[replication]\nmax-replicas = 1\n")
        (output_dir / "tikv.toml").write_text('[storage.block-cache]\ncapacity = "256MB"\n')
        pd_port, peer_port, kv_port, kv_status, sql_port, sql_status, s3_port, console_port = free_ports(8)
        pd_addr, peer_addr = f"127.0.0.1:{pd_port}", f"127.0.0.1:{peer_port}"
        pd_url, peer_url = f"http://{pd_addr}", f"http://{peer_addr}"

        def start(name, *options, env=None):
            log = stack.enter_context((output_dir / f"{name}.log").open("wb"))
            binary = args.rustfs if name == "rustfs" else args.bin_dir / name
            process = stack.enter_context(subprocess.Popen(
                [str(binary), *options], cwd=output_dir,
                stdout=log, stderr=subprocess.STDOUT, env=env,
            ))
            stack.callback(stop, process)
            return process

        access = "fixture" + secrets.token_hex(8)
        secret = secrets.token_hex(24)
        endpoint = f"http://127.0.0.1:{s3_port}"
        (output_dir / "rustfs").mkdir()
        rustfs = start("rustfs", "server", "--address", f"127.0.0.1:{s3_port}",
                       "--console-address", f"127.0.0.1:{console_port}", "rustfs",
                       env=dict(os.environ, RUSTFS_ACCESS_KEY=access, RUSTFS_SECRET_KEY=secret))
        store = boto3.client("s3", endpoint_url=endpoint, region_name="us-east-1",
                             aws_access_key_id=access, aws_secret_access_key=secret,
                             config=Config(connect_timeout=1, read_timeout=2,
                                           s3={"addressing_style": "path"}))

        def s3_ready():
            try:
                store.list_buckets()
                return True
            except (BotoCoreError, ClientError):
                return False

        wait_for(s3_ready, [rustfs])
        bucket = urlsplit(warehouse).netloc
        store.create_bucket(Bucket=bucket)
        for source, destination in staged["mapping"]:
            target = urlsplit(destination)
            assert target.scheme == "s3" and target.netloc == bucket
            store.upload_file(unquote(urlsplit(source).path), bucket, target.path.lstrip("/"))
        for name, location in staged["metadata"].items():
            responses[name] = load_catalog_response(store, location, cases_by_name[name])

        trace = ReadTrace(stack, s3_port) if args.trace_object_reads else None
        pd = start("pd-server", "--name=smoke", "--data-dir=pd", f"--client-urls={pd_url}",
                   f"--advertise-client-urls={pd_url}", f"--peer-urls={peer_url}",
                   f"--advertise-peer-urls={peer_url}", f"--initial-cluster=smoke={peer_url}",
                   "--config=pd.toml")

        def pd_ready():
            with urlopen(pd_url + "/pd/api/v1/health", timeout=1) as response:
                states = json.load(response)
                return bool(states) and states[0]["health"]

        wait_for(pd_ready, [pd])
        kv = start("tikv-server", f"--pd={pd_addr}", f"--addr=127.0.0.1:{kv_port}",
                   f"--advertise-addr=127.0.0.1:{kv_port}", f"--status-addr=127.0.0.1:{kv_status}",
                   "--data-dir=tikv", "--config=tikv.toml")
        tidb = start("tidb-server", "-store=tikv", f"-path={pd_addr}", "-host=127.0.0.1",
                     "-advertise-address=127.0.0.1", "-status-host=127.0.0.1", f"-P={sql_port}",
                     f"-status={sql_status}", "-config=tidb.toml", "-L=warn",
                     env=dict(os.environ, SSL_CERT_FILE=str(cert), AWS_REGION="us-east-1",
                              AWS_ACCESS_KEY_ID=access, AWS_SECRET_ACCESS_KEY=secret,
                              AWS_ENDPOINT_URL_S3=trace.endpoint if trace else endpoint, AWS_EC2_METADATA_DISABLED="true"))
        mysql = [args.mysql, "--no-defaults", "--protocol=TCP", "-h", "127.0.0.1",
                 "-P", str(sql_port), "-u", "root", "-N", "-B", "--comments", "--default-character-set=utf8mb4"]

        def mysql_ready():
            return subprocess.run(mysql + ["-e", "SELECT 1"], timeout=3, capture_output=True).returncode == 0

        wait_for(mysql_ready, [pd, kv, tidb])
        if trace is not None:
            trace.mysql = mysql[:]
        logs = stack.enter_context((output_dir / "mysql.log").open("wb"))
        compare_config = None
        if args.compare_tidb:
            compare_config = dict(host="127.0.0.1", port=sql_port, user="root",
                                  cases={name: dict(lake=f"reporting.exports.{name}", snapshot=cases_by_name[name]["snapshot"])
                                         for name in runtime_names},
                                  full_rows={name: [str(row[0]) for row in cases_by_name[name]["rows"]] for name in runtime_names})
        exercise_mysql(
            stack, mysql, logs, cases, [responses[case["name"]] for case in cases],
            publish, catalog_url, secondary_url, warehouse, pruning_cases, runtime_cases, output_dir, compare_config, trace, args.profile_metadata, args.footer_cache,
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixture-dir", type=lambda path: Path(path).resolve(), required=True)
    parser.add_argument("--bin-dir", type=lambda path: Path(path).resolve(), required=True)
    parser.add_argument("--rustfs", type=lambda path: Path(path).resolve(), required=True)
    parser.add_argument("--footer-cache", action="store_true", help="enable TiDB S3 footer cache in this isolated test")
    parser.add_argument("--profile-metadata", action="store_true", help="profile repeated same-snapshot manifest and footer I/O")
    parser.add_argument("--trace-object-reads", action="store_true", help="cross-check TiDB scan counters at the S3 HTTP boundary")
    parser.add_argument("--compare-tidb", action="store_true", help="also validate the TiDB side of the external comparison runner")
    parser.add_argument("--mysql", default="mysql", help="MySQL-compatible command-line client")
    args = parser.parse_args()
    if (args.profile_metadata or args.footer_cache) and not args.trace_object_reads:
        parser.error("--profile-metadata requires --trace-object-reads")
    output_dir = Path(tempfile.mkdtemp(prefix="tidb-iceberg-smoke-"))
    try:
        run(args, output_dir)
    except (Exception, KeyboardInterrupt):
        print(f"Smoke test logs: {output_dir}", flush=True)
        raise
    print(f"PASS: named Iceberg Catalog discovery and grants, TiKV JOIN, token rotation, historical reads by ID and timestamp, "
          f"and prepared snapshot refresh ({output_dir})")


if __name__ == "__main__":
    main()
