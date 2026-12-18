# File-boundary reader redistribution (#t14837)

This change is confined to the opt-in `iceberg.adaptive-prefetch` path. Default
and explicit non-adaptive scans continue through the original SDK iterator.
It does not alter SQL planning, reader limits, compression, batch sizes or S3
identity checks. No SDK fork or cgo dependency is required.

Eligible full-file scans register their current usable file-window demand with the node
budget. File windows acquire and return slots individually. Additional readers
use max-min fair shares among current byte-feasible file windows (uniterated
scans have zero demand); running files are never
preempted. Releasing a slot does not imply releasing buffered file bytes: a file
stays charged until its records have been consumed. A sibling can increase its
window at its next file boundary. Closing unregisters a lease exactly once;
remaining live slots stay charged until their actual task cleanup.

The existing one-reader progress exception is retained: if more scans start than
the allowance, each can still run one file. Additional admissions stop when the
node allowance is exhausted. This is **not** a new strict global 8-reader cap.

## Buffering and safety

A zero-depth per-file handoff regressed the single wide scan in the first
prototype. Use bounded per-file record channels so ordered delivery can overlap
other file decoding. Depth derives from the file's row count and Arrow batch
size, capped at 1,024 record descriptors. A scan-wide 32 MiB byte backpressure
also charges retained Arrow backing buffers (including sliced parents and
dictionaries). One head batch may enter a full queue to avoid ordered-delivery
deadlock, or exceed the cap by itself. Each active reader may additionally
hold its one already-decoded pending batch. This is a queued-buffer bound,
not a decoder, statement quota, or RSS bound. The original uneven-file adaptive
path preserves its zero-depth handoff. This neither assumes 64 files nor
changes Arrow batch size. Cancel/early stop joins producers and releases every
unconsumed buffered record before returning its file slot.

The original **64 MiB estimated compressed-file-byte** admission bound remains.
It was not a decoded Arrow or process-RSS cap and must not be presented as one.
Oversized files are charged a saturated weight and therefore read alone.
Splits, repeated paths, deletes and unknown file sizes retain the SDK path.
`EXPLAIN ANALYZE` adds `initial_readers` only for the adaptive iterator;
`readers` remains the maximum admitted window, not a simultaneous CPU count.

## Tests

```sh
go test -tags=intest -p 8 -count=1 -run TestIceberg ./pkg/icebergcatalog
go test -race -count=10 ./pkg/icebergcatalog/scan_reader_budget.go \
  ./pkg/icebergcatalog/scan_reader_budget_test.go
go build -p 8 -o /tmp/tidb-reader-new ./cmd/tidb-server
```

## Serial isolated A/B

Requires Python with boto3 and pymysql, private Spark-written REST/S3 fixture,
PD/TiKV and RustFS binaries. No production service is reused. Each process gets
its own local services and directory. The original fixture objects are only
read and copied to a private bucket. All queries pin its snapshot ID. Keep the
provided CPU affinity appropriate for the benchmark host, or edit it explicitly
and report the new environment. Do not overlap benchmark processes.

```sh
python tests/iceberg/reader_budget/run.py \
  --fixture "$FIXTURE" --out "$RESULTS" \
  --old "$OLD_TIDB" --new "$NEW_TIDB" \
  --pd "$PD" --tikv "$TIKV" --rustfs "$RUSTFS" \
  --order old,new,new,old --samples 4
python tests/iceberg/reader_budget/run.py \
  --fixture "$FIXTURE" --out "$IO_RESULTS" \
  --old "$OLD_TIDB" --new "$NEW_TIDB" \
  --pd "$PD" --tikv "$TIKV" --rustfs "$RUSTFS" \
  --order old,new --io-only
# Separate missing-object error-semantic check:
# same command, fresh --out, plus --io-only --missing-object
```

`results.json` is checkpointed after each batch. It includes SQL, binaries'
SHA256, results' CRC32, TiDB CPU seconds, 20 ms RSS samples' peak, SQL timings,
plans, cancellation checks and native-table isolation checks. `--io-only` runs
through an HTTP request probe and **must not** be used for performance claims.
It compares Parquet Range GET multisets and a separate full-data CRC aggregate.
LIMIT without ORDER BY checks only its row count and fixture invariants, not an
unspecified result order. Small-sample empirical p95 is not stable tail evidence.

Extract numeric scan metrics from private slow logs without exposing their SQL
or configuration:

```sh
go run ./tests/iceberg/reader_budget/metrics.go "$RESULTS/1-old/tidb-slow.log"
```

After preserving JSON, numeric CSV and necessary test logs, stop only the
runner-owned services (the runner does this on exit) and delete their RustFS,
PD/TiKV, spill and temporary-data directories. Keep the shared input fixture.

## Reader/page-read integration regression

After other benchmark runners have stopped, run the same arguments as `run.py`
with `page_integration.py` (omit `--order/--samples/--cleanup-data`). Use the
original baseline as `--old` and the merge candidate as `--new`. It serially
starts old/adaptive-off, new/off, new/on private clusters. This is correctness
and HTTP-I/O evidence, **not** a timed performance comparison. Checks include
`id < 20000` and end-range text pages 4 read / 84 skipped in both switch states,
SUM/CRC, dense and unsupported fallbacks, unchanged full-read Range multisets,
SQL cancellation and 1MiB statement quota cancellation with connection recovery.
Only runner-owned service/data directories are cleaned after normal exit.
