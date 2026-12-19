# Implementation Plan: Iceberg Queries on TiFlash MPP

**Branch**: `001-iceberg-tiflash-mpp` | **Date**: 2026-12-19 | **Spec**: [spec.md](./spec.md)

## Summary

Move Iceberg's primary physical scan and analytical execution into TiFlash MPP
while keeping TiDB as the SQL control plane and TiKV as the transactional/hot-data
layer. TiDB will reuse the existing `scanapi` and `icebergcatalog.ScanSource`
semantics to bind one format-owned version, authorize access, estimate work, and
build a versioned format-neutral external scan descriptor with an Iceberg adapter
payload. TiFlash will consume that descriptor through a native C++ Parquet/Arrow reader,
select the matching format adapter, and split
Parquet work across eligible MPP workers, use its existing object-storage and
columnar execution infrastructure, and perform Filter, Project, Exchange, Join,
and Aggregate before streaming bounded results to TiDB. The current TiDB reader
remains a capability-gated semantic baseline and migration fallback.

## Technical Context

**Language/Version**: TiDB Go toolchain from `go.mod`; TiFlash C++20/CMake toolchain
from the TiFlash repository. Shared transport types are generated from the
TiDB/TiFlash protobuf surface.

**Primary Dependencies**: TiDB planner/executor, `pkg/externaltable/scanapi`,
format adapter packages such as `pkg/icebergcatalog`, a format-neutral adapter
registry, Apache Iceberg Go metadata and Parquet readers for the
baseline, TiFlash DAG/MPP task manager, Exchange, runtime filter manager, and
existing S3/object-storage client and file cache.

**Storage**: Iceberg Catalog metadata plus Parquet and delete files in configured
object storage. TiKV remains the native transactional store. No full Iceberg lake
copy is introduced in TiKV.

**Testing**: Go unit and package tests, TiDB planner/executor regression suites,
Iceberg semantic fixtures, shared descriptor contract tests, TiFlash GoogleTest
unit tests, and TiFlash MPP/full-stack integration tests when the TiFlash checkout
is available.

**Target Platform**: Linux TiDB coordinator and Linux TiFlash MPP workers with
S3-compatible or supported remote object storage.

**Project Type**: Distributed SQL/database execution feature spanning a Go
coordinator, a C++ MPP worker, and a versioned cross-repository contract.

**Performance Goals**: Large balanced Iceberg scans must use all eligible workers
when enough work exists. Increasing from one to four eligible workers must reduce
scan wall time on a documented sufficiently large benchmark without exceeding
object-store, memory, or network limits. TiDB must receive bounded result streams
rather than full input datasets for Iceberg-only MPP plans.

**Constraints**: One immutable Iceberg snapshot per bound table and query.
Capability negotiation before remote reads. No credentials in descriptors or
telemetry. Safe cancellation, bounded retry, replayable splits, and explicit
fallback. Native TiKV and native TiFlash behavior must remain unchanged.

**Scale/Scope**: First release is read-only Iceberg Scan + Filter + Project with
fixed snapshots and balanced multi-file splits. Later phases add delete modes,
aggregations, Exchange-aware mixed joins, runtime filters, CDC consistency, and
selective hot-data materialization.

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

- **Thin, Typed and Format-Neutral Boundaries**: PASS. TiDB, TiFlash, TiKV, PD, and shared protocol responsibilities are
  separated by a versioned descriptor. Provider internals do not cross the API.
- **Snapshot and Semantic Correctness**: PASS. The plan binds one snapshot and
  schema identity and documents separate TiKV and Iceberg consistency points.
- **Native TiDB Compatibility**: PASS. Existing native routes and reader behavior
  remain guarded by capability checks and paired regression tests.
- **Evidence-Driven Testing**: PASS. Semantic fixtures, native suites, contract
  tests, failure injection, and TiFlash integration tests are required.
- **Cost and Resource Governance**: PASS. Split scheduling, worker eligibility,
  limits, skew, and cost-based mixed plans are explicit requirements.
- **Failure Safety and Observability**: PASS. Descriptor versioning, replayable
  splits, cancellation, fallback evidence, and bounded result streams are planned.

## Project Structure

### Documentation (this feature)

```text
specs/001-iceberg-tiflash-mpp/
├── plan.md
├── research.md
├── data-model.md
├── quickstart.md
├── repo-boundary.md
├── contracts/
│   ├── external-scan-descriptor.md
│   ├── iceberg-scan-descriptor.md
│   └── consistency-and-failure.md
└── tasks.md
```

### TiDB Source Code

```text
pkg/externaltable/scanapi/
├── scan.go                         # typed planning/reader boundary
├── catalog.go                      # statement-scoped binding boundary
├── descriptor.go                   # format-neutral descriptor envelope
└── capability.go                  # shared capability negotiation
pkg/externalformat/                # future adapter registration and lifecycle
└── adapter.go                      # format-neutral adapter interface
pkg/icebergcatalog/
├── scan.go                         # snapshot binding and scan baseline
├── inspect.go                      # snapshot/file inspection
├── predicate.go                    # predicate translation and estimates
└── descriptor.go                   # Iceberg adapter binding and split generation
pkg/planner/core/
├── preprocess.go                   # authorization and snapshot lifecycle
├── external_predicate.go           # external planner capability handling
├── external_scan.go                # external physical eligibility/cost gates
└── physical_plans.go               # external physical plan representation
pkg/executor/
└── external_scan.go                # baseline reader and future remote dispatch
tipb repository
└── external_scan.proto            # versioned SQL DAG/ExternalScan messages
kvproto repository
└── mpp_external_scan.proto        # MPP task/status messages only if required
pkg/executor/test/showtest/
└── iceberg_scan_test.go             # native and Iceberg SQL semantic regressions
```

### TiFlash Source Code (separate repository)

```text
dbms/src/Flash/Coprocessor/
├── DAGRequest.*                    # plan/protocol entry point
├── TiDBTableScan.*                 # existing scan parsing boundary
└── IcebergScan.*                   # new descriptor consumer and scan operator
dbms/src/Flash/Mpp/
├── MPPTask.*                       # task lifecycle/cancellation
├── MPPTaskManager.*                # dispatch, retry, and task ownership
└── IcebergSplitScheduler.*         # split assignment and replay
dbms/src/Storages/S3/
└── existing S3 client/file-cache code reused by IcebergScan
tests/
├── fullstack-test/mpp/             # MPP integration scenarios
└── gtest Iceberg connector tests   # descriptor, split, delete, and failure tests
```

**Structure Decision**: Keep generic coordinator contracts in TiDB's external scan API and add a
format-neutral adapter interface. Iceberg-specific descriptor generation remains
in `pkg/icebergcatalog`, while future formats implement sibling adapters. Extend
the shared TiDB/TiFlash protocol rather than embedding implementation objects. Add a native TiFlash scan operator under its existing Coprocessor/MPP
layers, reusing remote-storage and MPP lifecycle infrastructure. Maintain one
TiDB reader as a semantic baseline until the connector passes the migration gates.

## Phase 0: Research Summary

Research decisions and evidence are recorded in [research.md](./research.md).
The key resolved questions are the control/data-plane split, format-neutral
descriptor and adapter boundary, protocol owner, version/split semantics,
capability-gated fallback, and mixed-query consistency model.

## Phase 1: Design Summary

- [data-model.md](./data-model.md) defines snapshot bindings, descriptors, splits,
  worker capabilities, task lifecycle, consistency context, fallback decisions,
  and execution evidence.
- [contracts/external-scan-descriptor.md](./contracts/external-scan-descriptor.md)
  defines the format-neutral adapter and dispatch contract.
- [contracts/iceberg-scan-descriptor.md](./contracts/iceberg-scan-descriptor.md)
  defines the Iceberg specialization, compatibility, ownership, result, and
  semantic rules.
- [contracts/consistency-and-failure.md](./contracts/consistency-and-failure.md)
  defines read points, consistency modes, retry, cancellation, and fallback.
- [quickstart.md](./quickstart.md) defines the semantic, multi-worker, consistency,
  failure, and native-regression validation gates.
- [repo-boundary.md](./repo-boundary.md) defines TiDB, TiFlash, TiKV, PD, and
  shared-protocol ownership, change order, CI gates, and rollback boundaries.

## Cross-Repository Ownership, Mandatory Development Method, and Native Isolation

The first release spans TiDB, the tipb/kvproto protocol split, and TiFlash.
Every component must keep external-table code behind an explicit adapter, module,
or protocol boundary. Native TiDB, TiFlash, TiKV, and PD paths remain usable
without loading provider SDKs or external readers, and this is a release gate.
TiKV and PD remain unchanged for Iceberg scanning in V0/V1. TiDB continues to use
existing PD-backed store discovery and TiFlash health probes, while TiFlash
advertises format capabilities through a worker handshake. The complete matrix,
change order, compatibility windows, and rollback sequence are in
[repo-boundary.md](./repo-boundary.md).

The landing order is protocol compatibility, TiFlash consumer, TiDB producer,
then gated end-to-end enablement. Any proposed TiKV or PD change requires a new
compatibility contract and evidence that the existing APIs cannot satisfy it.

## Implementation Phases

### V0: Semantic and protocol foundation

Repository scope: tipb protocol + TiDB. TiFlash consumer work may land behind
a disabled capability gate. TiKV and PD are unchanged.

1. Freeze the format-neutral descriptor, adapter registry, and capability contract
   with TiDB/TiFlash owners.
2. Add the format-neutral adapter interface and Iceberg descriptor generation from
   bound `ScanSource`, projected schema,
   safe predicates, snapshot metadata, file splits, and resource limits.
3. Add capability gating and explain/runtime evidence while keeping the existing
   reader as the selected execution path.
4. Add contract tests for snapshot identity, split ownership, credential redaction,
   version negotiation, and fallback reasons.

### V1: TiFlash external scan connector (Iceberg adapter first)

Repository scope: TiFlash plus TiDB integration tests. Shared protocol remains
backward compatible. TiKV and PD are unchanged.

1. Parse and validate the format-neutral descriptor and select the matching
   format adapter in TiFlash's DAG/Coprocessor boundary.
2. Reuse TiFlash object-storage credentials, S3 random access, read limiting, and
   cache infrastructure through the selected format adapter.
3. Implement the Iceberg adapter's native C++ Parquet/Arrow Scan + Filter +
   Project for fixed snapshots, reusing TiFlash S3RandomAccessFile, read limiter,
   cache, and columnar execution.
4. Stream typed columnar batches through the existing MPP task/result path.
5. Run semantic comparisons against the TiDB baseline and retain fallback for any
   unsupported capability.

### V2: MPP execution completeness

Repository scope: primarily TiFlash, with TiDB planner/evidence changes. A PD
change is out of scope unless a resource/topology requirement is demonstrated.

1. Add split scheduler re-assignment, retry, cancellation, and task evidence.
2. Add delete-file support and schema-evolution/type/timezone conformance.
3. Push Partial/Final Aggregate and Exchange into the TiFlash plan.
4. Add runtime-filter propagation with correctness-preserving late/no-filter paths.
5. Benchmark balanced, skewed, tiny-file, cold, warm, and missing-statistics cases.

### V3: Mixed query optimization

Repository scope: TiDB and TiFlash. TiKV remains the native input path.

1. Add external-format and native TiKV/native TiFlash alternatives to the cost
   model.
2. Keep large joins and aggregates in TiFlash MPP when estimates and capabilities
   support it, including broadcast-small-side and pre-aggregation choices.
3. Record explicit mixed-query consistency context and expose it in diagnostics.
4. Test joins across data distributions, join shapes, worker counts, and failures.

### V4: Lifecycle and selective materialization

Repository scope: potentially TiDB, TiKV, PD, and CDC components. This phase
requires a separate cross-repository consistency and materialization design.

1. Define CDC watermark semantics and cross-engine consistency evidence.
2. Add selective hot-data materialization for explicitly approved workloads.
3. Keep cold history in Iceberg and route hot/temperature-aware queries by cost.
4. Add a second-format mock/conformance adapter and verify generic planner and
   task interfaces remain unchanged. Remove or narrow provider fallbacks only
   after semantic and native gates pass.

## Risks and Mitigations

- **Protocol drift**: version the format-neutral descriptor, negotiate format and
  capabilities, and require
  cross-repository contract tests before enabling a new route.
- **Snapshot inconsistency**: bind snapshot and schema once and include them in
  every split and retry.
- **Delete/schema semantics gap**: gate capabilities, compare with the reader,
  and use fallback until conformance passes.
- **Partial-result duplication**: commit split ownership once and replay from a
  known boundary after failure.
- **Object-store overload**: enforce request, byte, memory, and concurrency limits
  and benchmark cold/warm behavior.
- **Native TiDB regressions**: keep Iceberg paths capability-gated and run paired
  native regression tests.
- **Cross-engine consistency overclaim**: expose separate read points and require
  watermark/materialization evidence for stronger guarantees.

## Constitution Re-check After Phase 1 Design

- **Thin, Typed and Format-Neutral Boundaries**: PASS. The contract is explicit and implementation
  independent.
- **Snapshot and Semantic Correctness**: PASS. Snapshot, schema, deletes, and
  consistency modes are data-model entities and contract rules.
- **Native TiDB Compatibility**: PASS. Existing reader and native suites remain
  mandatory gates.
- **Evidence-Driven Testing**: PASS. Quickstart and task phases require semantic,
  contract, native, failure, and performance evidence.
- **Cost and Resource Governance**: PASS. Limits and worker eligibility are in
  requirements, data model, and rollout phases.
- **Failure Safety and Observability**: PASS. Retry/cancel/fallback and evidence
  fields are specified before implementation.

## Complexity Tracking

No constitution violations require justification. The cross-repository protocol
is required by the stated TiDB control-plane and TiFlash data-plane architecture,
while the existing TiDB reader remains the simpler fallback during migration.
