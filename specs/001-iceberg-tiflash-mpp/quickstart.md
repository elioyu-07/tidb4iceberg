# Quickstart Validation: Iceberg Queries on TiFlash MPP

This guide validates the first read-only slice and its safety gates. It assumes a
TiDB test environment, an Iceberg REST or Hive Catalog, object storage reachable
by TiFlash, and at least one eligible TiFlash worker. Multi-worker scenarios need
at least four workers.

## 1. Validate the existing TiDB semantic baseline

1. Register or select a fixture Iceberg table containing multiple Parquet files,
   a fixed snapshot, nulls, partition transforms, and at least one delete-file
   fixture when the provider supports it.
2. Run supported filter/project SQL through the existing TiDB reader.
3. Save result rows, errors, selected snapshot ID, file count, and bytes as the
   baseline evidence.
4. Run native TiKV and native TiFlash regression SQL in the same environment.

## 2. Validate descriptor and capability negotiation

1. Explain a supported Iceberg query and verify the plan records the bound
   snapshot, projected columns, predicate, split count, and selected route.
2. Advertise a worker set that supports the descriptor version and Parquet
   Scan/Filter/Project. Verify dispatch succeeds.
3. Advertise an older or incomplete worker capability. Verify dispatch is rejected
   before object-store reads and the fallback reason is recorded.
4. Inspect diagnostics and confirm no storage credential or token appears.

## 3. Validate multi-worker scan

1. Use a table large enough to create at least four balanced splits.
2. Run the supported query with four eligible workers.
3. Verify each split has one owner attempt, workers read disjoint assignments, and
   the result matches the baseline independent of row order.
4. Repeat with one worker draining and one worker unavailable. Verify the
   scheduler selects eligible workers and reports the assignment.

## 4. Validate snapshot and consistency semantics

1. Start a query while a new Iceberg snapshot is committed.
2. Verify every split uses the snapshot selected at query start.
3. Join the Iceberg table with a TiKV table and inspect diagnostics for separate
   TiKV read timestamp and Iceberg snapshot ID.
4. Verify the query does not report cross-engine strong consistency without a CDC
   watermark or materialization contract.

## 5. Validate failure, retry, and cancellation

1. Fail a worker before split completion and verify the split is replayed from the
   same snapshot with no duplicate or missing rows.
2. Fail a worker after partial output and verify the partial attempt is discarded
   before retry or full-query fallback.
3. Cancel a running query and verify all scan, decode, Exchange, and result tasks
   stop by the configured deadline.
4. Compare retry/fallback results with a fresh fixed-snapshot baseline.

## 6. Required evidence before enabling the path

Record the commit or build identifiers, worker count, snapshot ID, data shape,
statistics state, cold/warm object-store state, split distribution, timings,
bytes, retries, fallback decisions, and native regression results. Do not enable
the route by default until the semantic comparison and native regression gates
pass.

## 7. Validate multi-format decoupling

1. Register a mock or second-format conformance adapter that exposes a version,
   snapshot binding, projection, predicate, and split payload through the generic
   contract.
2. Run planner and task lifecycle contract tests without adding a format branch to
   generic planner, executor, cancellation, retry, or result streaming code.
3. Advertise a worker that supports the shared protocol but not the requested
   format. Verify the coordinator rejects the format or selects that provider's
   fallback before opening data files.
4. Confirm the Iceberg adapter still owns Iceberg snapshot, manifest, partition,
   delete, and schema translation rather than leaking those fields into generic
   entities.

## 8. Validate cross-repository release boundaries

1. Record exact SHAs for the shared protocol, TiDB, TiFlash, TiKV, and PD builds.
2. Run the protocol compatibility matrix before enabling the TiDB producer.
3. Run TiFlash descriptor/capability tests, then TiDB planner/fallback tests.
4. Run unchanged TiKV and PD baseline suites and verify no Iceberg data-plane
   dependency was added in V0/V1.
5. Enable the feature only after the integrated matrix passes. Verify disabling
   the TiDB capability gate routes new queries to the TiDB reader while existing
   protocol versions drain safely.
6. Store branch names, protocol version, CI URLs, rollback order, and evidence for
   every repository in the release record.

## 9. Current contract evidence

The following contract-level checks are implemented in the working branches.

- TiDB `tilake/external-scan-descriptor` adds immutable consistency context,
  redacted execution evidence, replayable split lifecycle, bounded retry,
  cancellation hooks, no-partial-result fallback, provider-neutral route
  selection, delete/schema/timezone policy checks, and a second-format adapter
  registry. `go test ./pkg/externaltable/scanapi ./pkg/externalformat` passes
  with the repository Go toolchain.
- TiFlash `tilake/external-scan-capability` adds an independent
  `IcebergSplitScheduler` with staged output, idempotent completion, retry
  reassignment, cancellation propagation, and fallback isolation. After
  installing GCC/Clang, the standalone GoogleTest binary ran all three scheduler
  tests successfully. The full TiFlash build and descriptor-capability binary
  still require the repository's generated/protobuf dependency set.
- tipb `tilake/external-scan-protocol` is at `4ee2576` and TiFlash capability
  validation is at `f4cb1c1`. These are protocol/worker contract branches only.

The native TiFlash Parquet/Arrow reader, full-stack failure injection, and
cross-repository release matrix still require the selected TiFlash build
environment and owner review. The local TiFlash CMake configuration now reaches
the AWS SDK source patch step with Clang and system dependencies installed, but
the pinned `contrib/aws` plus aws-c-* submodules are not downloaded yet. The
capability gate therefore remains disabled by default until those gates are
recorded.
