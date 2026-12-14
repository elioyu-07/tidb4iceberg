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

"""Exercise one authenticated Iceberg table on a temporary TiDB/TiKV cluster."""

import argparse
import contextlib
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import queue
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


def load_catalog_response(case):
    location = case["metadata_location"]
    metadata = json.loads(Path(unquote(urlsplit(location).path)).read_text())
    if metadata["current-snapshot-id"] != case["snapshot"]:
        raise ValueError(f"metadata snapshot does not match fixture case {case['name']}")
    return {"metadata-location": location, "metadata": metadata}


def replace_token(path, token):
    replacement = path.with_suffix(".next")
    fd = os.open(replacement, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as stream:
        stream.write(token + "\n")
    replacement.replace(path)


def sql_literal(value):
    return "'" + value.replace("\\", "\\\\").replace("'", "''") + "'"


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


def exercise_mysql(stack, command, logs, catalog_url, warehouse, cases, responses, publish):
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
    registration = (
        "CREATE EXTERNAL TABLE test.iceberg_orders USING ICEBERG OPTIONS ("
        f"catalog_uri = {sql_literal(catalog_url)}, namespace = 'checks', table_name = 'v2_pos', "
        f"data_root = {sql_literal(warehouse)})"
    )
    check_results(client, output, registration, [])
    check_results(client, output, "CREATE TABLE test.native_orders (id BIGINT PRIMARY KEY)", [])
    check_results(client, output, "INSERT INTO test.native_orders VALUES (2), (3), (99)", [])
    check_results(client, output, "SHOW DATABASES LIKE 'lake_%'", ["lake_checks", "lake_exports"])
    check_results(client, output, "SHOW TABLES FROM lake_checks", ["v1", "v2_pos"])
    check_results(client, output, "SHOW TABLES FROM lake_exports", ["v2_eq"])
    check_results(
        client, output,
        "SELECT a.id FROM lake_checks.v1 a JOIN lake_checks.v2_pos b ON a.id = b.id "
        "JOIN test.native_orders n ON a.id = n.id ORDER BY a.id",
        ["2", "3"],
    )
    check_results(client, output, "SELECT id FROM lake_exports.v2_eq ORDER BY id", ["11", "13"])
    check_results(client, output, "CREATE USER 'catalog_reader'@'%'", [])
    check_results(client, output, "GRANT SELECT ON lake_checks.v2_pos TO 'catalog_reader'@'%'", [])
    reader_command = command + ["--user=catalog_reader"]
    reader = subprocess.run(
        reader_command + ["-e", "SHOW TABLES FROM lake_checks; SELECT COUNT(*) FROM lake_checks.v2_pos"],
        check=True, capture_output=True, text=True, timeout=30,
    )
    if reader.stdout.splitlines() != ["v2_pos", "4"]:
        raise RuntimeError(f"unexpected Catalog visibility or rows for the reader: {reader.stdout!r}")
    check_results(client, output, "REVOKE SELECT ON lake_checks.v2_pos FROM 'catalog_reader'@'%'", [])
    denied = subprocess.run(
        reader_command + ["-e", "SELECT COUNT(*) FROM lake_checks.v2_pos"],
        capture_output=True, text=True, timeout=30,
    )
    if denied.returncode == 0 or "1142" not in denied.stderr:
        raise RuntimeError(f"unexpected Catalog query after revocation: {denied.stderr!r}")

    check_results(
        client, output,
        "SELECT id, category FROM test.iceberg_orders ORDER BY id",
        ["\t".join(row) for row in cases[0]["rows"]],
    )
    check_results(
        client, output,
        "SELECT o.id FROM test.iceberg_orders o JOIN test.native_orders n ON o.id = n.id ORDER BY o.id",
        ["2", "3"],
    )
    check_results(client, output, "SELECT COUNT(*) FROM test.iceberg_orders WHERE category = 'blue'", ["2"])
    check_results(
        client, output,
        "PREPARE orders FROM 'SELECT id FROM test.iceberg_orders WHERE id >= ? ORDER BY id'",
        [],
    )
    check_results(client, output, "SET @min_id = 2", [])
    check_results(
        client, output, "EXECUTE orders USING @min_id",
        [row[0] for row in cases[0]["rows"] if int(row[0]) >= 2],
    )
    show = "SHOW SNAPSHOTS FROM test.iceberg_orders"
    check_results(client, output, show, snapshot_rows(responses[0]["metadata"]))
    publish()
    check_results(client, output, show, snapshot_rows(responses[1]["metadata"]))
    check_results(client, output, "SELECT id FROM lake_checks.v2_pos ORDER BY id", ["1", "3", "4"])
    for case in cases:
        historical = (
            "SELECT id, category FROM test.iceberg_orders "
            f'FOR VERSION AS OF {case["snapshot"]} ORDER BY id'
        )
        check_results(client, output, historical, ["\t".join(row) for row in case["rows"]])
    check_results(
        client, output, "EXECUTE orders USING @min_id",
        [row[0] for row in cases[1]["rows"] if int(row[0]) >= 2],
    )
    check_results(client, output, "SELECT @@last_plan_from_cache", ["0"])
    check_results(client, output, "DEALLOCATE PREPARE orders", [])


def run(args, output_dir):
    cases_by_name = {case["name"]: case for case in json.loads((args.fixture_dir / "cases.json").read_text())}
    cases = [cases_by_name[name] for name in ("v2_pinned_before_delete", "v2_position_delete")]
    responses = [load_catalog_response(case) for case in cases]
    v1_response = load_catalog_response(cases_by_name["v1_current"])
    equality_response = load_catalog_response(cases_by_name["v2_equality_delete"])
    warehouse = (args.fixture_dir / "warehouse").as_uri()
    token_file = output_dir / "catalog-token"
    catalog_state = ("iceberg-smoke-first-token", responses[0])
    replace_token(token_file, catalog_state[0])

    def publish():
        nonlocal catalog_state
        catalog_state = ("iceberg-smoke-rotated-token", responses[1])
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
            elif route == "/catalog/v1/namespaces/checks/tables":
                body = {"identifiers": [{"namespace": ["checks"], "name": name} for name in ("v1", "v2_pos")]}
            elif route == "/catalog/v1/namespaces/exports/tables":
                body = {"identifiers": [{"namespace": ["exports"], "name": "v2_eq"}]}
            elif route == "/catalog/v1/namespaces/checks/tables/v2_pos":
                body = response
            elif route == "/catalog/v1/namespaces/checks/tables/v1":
                body = v1_response
            elif route == "/catalog/v1/namespaces/exports/tables/v2_eq":
                body = equality_response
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
        catalog = stack.enter_context(ThreadingHTTPServer(("127.0.0.1", 0), CatalogHandler))
        tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        tls.load_cert_chain(cert, key)
        catalog.socket = tls.wrap_socket(catalog.socket, server_side=True)
        threading.Thread(target=catalog.serve_forever, daemon=True).start()
        stack.callback(catalog.shutdown)
        catalog_url = f"https://127.0.0.1:{catalog.server_port}/catalog"
        (output_dir / "tidb.toml").write_text(
            f'enable-telemetry = false\n[iceberg]\nregistered-catalog-uri = "{catalog_url}"\n'
            f"registered-catalog-token-file = {json.dumps(str(token_file))}\n"
            "[iceberg.catalogs.reporting]\n"
            f"uri = {json.dumps(catalog_url)}\n"
            f"data-root = {json.dumps(warehouse)}\n"
            f"token-file = {json.dumps(str(token_file))}\n"
            "[iceberg.catalogs.reporting.namespaces]\n"
            'lake_checks = ["checks"]\n'
            'lake_exports = ["exports"]\n'
        )
        (output_dir / "pd.toml").write_text("[replication]\nmax-replicas = 1\n")
        (output_dir / "tikv.toml").write_text('[storage.block-cache]\ncapacity = "256MB"\n')
        pd_port, peer_port, kv_port, kv_status, sql_port, sql_status = free_ports(6)
        pd_addr, peer_addr = f"127.0.0.1:{pd_port}", f"127.0.0.1:{peer_port}"
        pd_url, peer_url = f"http://{pd_addr}", f"http://{peer_addr}"

        def start(name, *options, env=None):
            log = stack.enter_context((output_dir / f"{name}.log").open("wb"))
            process = stack.enter_context(subprocess.Popen(
                [str(args.bin_dir / name), *options], cwd=output_dir,
                stdout=log, stderr=subprocess.STDOUT, env=env,
            ))
            stack.callback(stop, process)
            return process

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
                     env=dict(os.environ, SSL_CERT_FILE=str(cert)))
        mysql = [args.mysql, "--no-defaults", "--protocol=TCP", "-h", "127.0.0.1",
                 "-P", str(sql_port), "-u", "root", "-N", "-B"]

        def mysql_ready():
            return subprocess.run(mysql + ["-e", "SELECT 1"], timeout=3, capture_output=True).returncode == 0

        wait_for(mysql_ready, [pd, kv, tidb])
        logs = stack.enter_context((output_dir / "mysql.log").open("wb"))
        exercise_mysql(
            stack, mysql, logs, catalog_url, warehouse, cases, responses, publish,
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fixture-dir", type=lambda path: Path(path).resolve(), required=True)
    parser.add_argument("--bin-dir", type=lambda path: Path(path).resolve(), required=True)
    parser.add_argument("--mysql", default="mysql", help="MySQL-compatible command-line client")
    args = parser.parse_args()
    output_dir = Path(tempfile.mkdtemp(prefix="tidb-iceberg-smoke-"))
    try:
        run(args, output_dir)
    except (Exception, KeyboardInterrupt):
        print(f"Smoke test logs: {output_dir}", flush=True)
        raise
    print(f"PASS: named Iceberg Catalog discovery and grants, TiKV JOIN, token rotation, historical reads, and prepared snapshot refresh ({output_dir})")


if __name__ == "__main__":
    main()
