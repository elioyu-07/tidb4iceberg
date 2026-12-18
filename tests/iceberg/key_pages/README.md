# #t14835 integer key pages

Base: integrated `8d57737bd6` (already contains #t14830); do not apply the old patch again.
Only `pkg/icebergcatalog/` changes; no shared SQL/planner logic, SDK fork,
compression/concurrency/default-config/dependency changes.

The existing late-string path is narrowed further for physical required,
plain signed INT64, non-dictionary columns with type-defined order and both
ColumnIndex/OffsetIndex. Each index is capped at 64 KiB, total index bytes must
be <=1/8 of the full key chunk, selected key window+indexes <=1/2 the chunk,
and window <= 4 MiB. Signed min/max excludes impossible pages only; every retained
actual value is checked again. Bounds need not be sorted across pages. Invalid
or unsupported semantics use the prior full-key reader; I/O/decode errors are
returned. OffsetIndex first-row positions align independently partitioned key
and text pages, including partial overlap. No key/text page-ordinal assumption.

EXPLAIN adds late_key_total/candidates once both key indexes have been validated,
including cost fallbacks. late_key_pages counts successfully decoded optimized
pages, or all known pages after a successful full-key cost fallback. Missing or
unsupported indexes leave these page counts unknown (zero), not guessed. A valid
index excluding every page reports a positive total with zero candidates/read.
These are not SDK fallback page counts. late_key_index_bytes records
index reads, including cost fallbacks. Bytes are interface-returned index bytes,
not HTTP totals. Text counters keep their original meaning. A contiguous window
may include intervening non-candidate pages; this first version does not split
far-apart windows (that is #t14839).

## Run serially, isolated services only

```
go build -o /private/base ./cmd/tidb-server  # on 8d baseline, before editing
# candidate checkout:
go build -o /private/new ./cmd/tidb-server
go test -tags=intest -count=1 ./pkg/icebergcatalog
go test -race -tags=intest -count=5 -run '^TestIcebergLate' ./pkg/icebergcatalog
TILAKE_ICEBERG_FIXTURE_DIR=/path/to/parity-fixture \
  go test -v -tags=intest -count=1 -run '^TestIcebergSparkParity$' ./pkg/executor/test/showtest
python tests/iceberg/key_pages/run.py --fixture "$FIXTURE" --out /private/paired \
  --old /private/base --new /private/new --pd "$PD" --tikv "$TIKV" --rustfs "$RUSTFS" --pairs 7
```
Python needs boto3,
pymysql. Each dataset has one private PD/TiKV/RustFS/REST, alternating TiDB
static binaries, 7 AB/BA pairs. All queries use the original 20M / 64-file snapshot
1251475918626760668. Configuration readers=auto (0), actual sparse readers=2,
adaptive=false, GOMAXPROCS=8, GOMEMLIMIT=4GiB. Affinity TiDB 32–39, S3 40–43,
PD 44–45, TiKV 46–47, client 48–51; shared host, not dedicated-machine claims.
Each process gets identical warmup+EXPLAIN before one formal execution per case.
CPU, total allocation and 2ms-sampled RSS accompany wall time, not hard bounds.

`run.py --io --pairs 1` is a separate traced diagnostic (not performance):
actual HTTP GET/Range/body bytes, CRC and same results. Timings from the proxy
are not production timing samples. `contracts.py` additionally exercises
adaptive off/on, cancellation in full scan and slow page consumer, 1 MiB quotas,
connection reuse and native-table zero external requests. It compares dense,
full/MOD Range multisets unchanged. Files are synthetic, immutable source read
only. Owned services stop and own storage is removed after evidence is saved.

`metrics/` exports numeric per-SQL slow-log scan metrics (no SQL/config/auth),
aligned to the client completion timestamp/duration in results.json. Interface
opens are **not** GET. HTTP counts come from separate I/O diagnostics, not
fabricated per-formal-query HTTP observations.

Results and any limitations are in RESULTS.md. No push/merge/deployment or
remote CI/production/cloudS3 testing is implied by these local tools.

The original attachment `page_perf.py` is rerun unchanged with its provided private launcher (the helper already supplies isolated temp paths). It is supplementary, not mixed with the 7 paired samples. To verify missing-object SQL errors, reuse `reader_budget/run.py --io-only --missing-object --adaptive false --order old,new` with the same binary/fixture/service arguments. This fault test drops one copy-plan entry only; source inputs are unchanged.
