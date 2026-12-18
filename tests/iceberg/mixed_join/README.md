# TiLake Iceberg and TiKV mixed workload

The workload uses Spark 3.5.6 and Iceberg 1.10.0 to write a versioned orders
table, partitioned by day and store ID. Spark computes the reference results
from that snapshot and deterministic customer and store dimensions. The runner
loads the dimensions into TiKV and the Iceberg table into an isolated RustFS
bucket behind an authenticated TLS REST Catalog. Each TiLake report pins the
same Iceberg snapshot and its result is checked against Spark on every run.

## Reproduce

Build TiDB with the Go version in `go.mod` and supply compatible PD and TiKV
binaries and RustFS 1.0.7. The fixture requires Java 17, `pyspark==3.5.6`, the
Iceberg Spark 3.5 Scala 2.12 runtime 1.10.0, and the SQLite JDBC 3.46.1.3 jar.
The runner requires OpenSSL, boto3, and PyMySQL 1.1.2. Run from the repository
root with an empty destination for each script.

```sh
bench_tmp=$(mktemp -d)
SPARK_LOCAL_IP=127.0.0.1 python tests/iceberg/mixed_join/make_fixture.py \
  --jars-dir /path/to/jars --output "$bench_tmp/fixture"

python tests/iceberg/mixed_join/run_bench.py \
  --fixture "$bench_tmp/fixture" --out "$bench_tmp/baseline" \
  --tidb /path/to/tidb-server --pd /path/to/pd-server \
  --tikv /path/to/tikv-server --rustfs /path/to/rustfs
```

Keep the generated fixture in place, since Spark's copy plan refers to local
files by absolute path. Reuse it for comparisons with a different binary or
reader count. Set `--phase plans` or `--phase mixed` to rerun either part.
For an optimizer change, use `--default-plan-only` to compare unhinted plans.
The default fixture has one million orders in 64 files, 100,000 customers,
and four stores.

## What the runner measures

- Seven reports cover two and three tables, one day and the whole snapshot,
  and selective filters on the customer and store dimensions. The same SQL
  builder feeds the Spark reference and TiLake. For each TiLake query, compare
  the default plan with two candidate plans using JOIN hints. Inspect the
  saved EXPLAIN ANALYZE and warnings to see which hints took effect.
- Per variant, the runner rotates execution order after warming up and saves
  all client-side latencies, p50 and p95, scan tasks selected, total storage
  opens, reader count, and actual bytes read, including metadata. The generated
  Parquet files are small enough for one task per file. Full plans show
  estimated and actual rows.
- The mixed run holds the target TiKV point-read rate constant across zero,
  one, and four concurrent three-table reports. It records achievable point
  throughput, request p95, and p95 including scheduling delay. Lake throughput
  uses completions inside the timed window. In-flight reports finish and their
  latencies are also retained. Keep the host otherwise idle when comparing
  versions.
- Results and service logs go in the output directory. The services bind
  loopback on dynamically selected ports and stop when the runner exits.
  This is a single-host S3-protocol baseline. Run with the target storage and
  deployment before setting production latency objectives.

## Initial baseline

At TiLake commit `ce15331`, all seven reports matched Spark. The default
three-table plan picked an index join on customers after underestimating
the result of the orders–stores join. For the one-day query this was
4 estimated rows versus 62,500 actual. The customers-first alternative
used hash joins and reduced p50 from 488 to 121 ms with the same four
files. For the full snapshot the corresponding p50 was 5,467 versus
1,141 ms, with the same 64 files.

At a target 100 point reads/s, the point p95 with zero, one, and four
concurrent lake reports was 3.3, 18.1, and 114.0 ms respectively.

## Same-plan runtime pruning benchmark

Add `--runtime-pruning-ab` to the runner command to test sparse, dense, and
above-budget key sets using the same hash join shape and snapshot in both
modes. It stores both plans, I/O, build wait, Arrow peaks and per-query latency
samples, then runs 0, 1 and 4 concurrent lake workers while measuring native
TiKV point reads. The report includes sampled TiDB RSS (Linux `/proc`); it is
not a cluster memory total. `--tidb-gomemlimit` can cap the benchmark's Go heap
softly on constrained machines; record it with the result and do not compare
runs with different limits as if they used identical settings.

### Default-plan regression (M1)

Use `--phase plans --case three_day --case three_store --case three_full
--case two_day` to cover the historical three-way date estimate (4 estimated
versus 62,500 actual rows on the original baseline), selective builds, full
coverage, and the two-table control. Each plan and its per-operator estimate
and actual output are retained. The runner excludes duplicate shapes and
hinted plans that emit warnings from the measured candidate set; results
from every SQL variant are still checked against Spark.

Use `--plan-check-only` for a correctness/plan run. For controlled timing,
use repeated samples and `--enforce-plan-target` to fail if no distinct
candidate was tested or if the default exceeds `--plan-p95-ratio` times the
best measured candidate (default 1.25). The best measured candidate is not
a proof of the globally best plan. Do not use a short or shared-host run as
a performance gate.

Add `--check-runtime-candidate-cost` to verify cost integration without a
large load. It tests an analyzed selective dimension, an analyzed dense
one, and a dimension without usable statistics. It records estimated savings
from the JOIN plan alongside actual opens and build wait. The cost model
currently credits only small integer identity-pruning cases with complete
partition statistics. Use the same standalone runtime toggle to verify
results; the toggle intentionally does not alter the selected JOIN plan.

## Four-table JOINs with a large manifest set

Generate the Spark reference, then run the isolated TiKV and RustFS comparison.

```sh
bench_tmp=$(mktemp -d)
SPARK_LOCAL_IP=127.0.0.1 python tests/iceberg/mixed_join/make_four_table_fixture.py \
  --jars-dir /path/to/jars --output "$bench_tmp/fixture"

python tests/iceberg/mixed_join/run_four_table.py \
  --fixture "$bench_tmp/fixture" --out "$bench_tmp/result" \
  --tidb /path/to/tidb-server --pd /path/to/pd-server \
  --tikv /path/to/tikv-server --rustfs /path/to/rustfs
```

The reference pins an evolved snapshot with 3,072 data files and a position
delete. The four active files contain 65,535 visible order rows. The remaining
files exercise manifest pruning. Both queries join orders to the same three
TiKV dimensions, with sparse and dense build-side filters. The sparse query's
store equality is derived through the JOIN and can prune order files at runtime.

Read `joins.json` for the Spark result check, actual candidate shapes and
duplicate orders, per-operator row counts, Iceberg files and bytes, planning
samples and raw query latency samples. Each legal connected left-deep order is
requested with `STRAIGHT_JOIN`. The reported p95 target compares the default
against the fastest measured shape on the same server and snapshot. Run in an
otherwise idle environment and pin the same CPUs when comparing binaries.


## Uneven file sizes: adaptive prefetch

Generate the same rows with two older daily files and newer day/store files
using `make_fixture.py --uneven-file-sizes --rows-per-day 1250000` in addition to
the normal output and JAR arguments. The partition spec evolves between the
two writes. Compare the same snapshot and full scan with `[iceberg].read-concurrency = 4`
on both nodes, and `adaptive-prefetch` enabled on only one:

```sql
SELECT COUNT(*), SUM(id), SUM(OCTET_LENGTH(payload)) FROM lake_bench.bench.orders;
```

First compare rows with Spark. Then compare warmed latencies, data paths and
bytes, and the `EXPLAIN ANALYZE` reader and allocation counters. Use a narrow
or uniform-file scan as a control; enabling the option does not guarantee
that a query uses it. For load isolation, run TiKV point reads through a
separate TiDB instance on disjoint physical cores.
