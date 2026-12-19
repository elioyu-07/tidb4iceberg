<!--
Sync Impact Report
- Version change: 1.2.0 → 1.2.1
- Modified principles: native-component isolation clarified as a preferred default with professional-judgment exceptions
- Added sections: documented exception process for boundary trade-offs
- Removed sections: absolute native-path isolation obligation
- Follow-up TODOs: none
-->
# TiLake Architecture Refactor Constitution

## Core Principles

### I. Thin, Typed and Format-Neutral Boundaries
TiDB owns SQL entry, authorization, optimization, snapshot selection, task
lifecycle, and result aggregation. TiFlash owns distributed external table-format scanning and MPP execution. TiKV remains the transactional and hot-row storage layer. Cross-
component behavior MUST use explicit typed contracts such as format-neutral scan
descriptors, format-specific bindings, splits, schemas, capabilities, cancellation,
retries, and statistics. Provider-specific implementation objects MUST NOT leak through generic planner or
executor APIs. Components SHOULD enter external-table behavior through explicit adapters or
contract boundaries, and SHOULD keep native table scans, native MPP operators, TiKV transactional paths,
and PD topology paths independently usable without loading external-table implementation code. A component
may use a narrower native integration when professional judgment shows that it reduces risk or preserves
required compatibility, provided the exception is documented and tested.

### II. Snapshot and Semantic Correctness
Every Iceberg worker in one query MUST read the same explicitly bound snapshot
and schema identity. Manifest pruning, partition transforms, schema evolution,
Parquet decoding, equality deletes, position deletes, null behavior, time zones,
and type conversions MUST preserve SQL semantics. TiKV MVCC timestamps and
Iceberg snapshots MUST be represented as separate consistency points. Mixed
queries MUST declare their consistency model and MUST NOT claim cross-engine
strong consistency without a defined CDC watermark or materialization contract.

### III. Native TiDB Compatibility
Changes to shared TiDB planner, privilege, executor, protocol, or MPP paths MUST
preserve ordinary native-table behavior. Every reproduced native regression MUST
have a paired native check in the relevant CI package. Table-format-specific behavior MUST be enabled by explicit capability checks and MUST NOT bypass existing
privilege, transaction, read-only, role, alias, or error-handling rules.

### IV. Evidence-Driven Testing
New contracts MUST have unit tests for validation and failure behavior, provider
conformance tests for Iceberg semantics, and integration tests for TiDB-to-
TiFlash execution boundaries when those components are available. Tests MUST
cover successful execution, unsupported capabilities, snapshot changes, missing
or malformed metadata, deletes, cancellation, retry, skew, empty input, nulls,
and missing statistics. A change is not complete until targeted tests and the
relevant native TiDB regression package pass.

### V. Cost and Resource Governance
The optimizer MUST choose TiKV, native TiFlash, Iceberg TiFlash MPP, or a mixed
plan from query semantics, estimates, resource limits, and node capabilities.
The scheduler MAY select all eligible workers for a large scan, but MUST NOT
force every node to start for a small query. Split assignment MUST bound skew,
object-store concurrency, memory, network, and metadata work. Cost-based
pushdown and runtime filters MUST have a correctness-preserving fallback.

### VI. Failure Safety and Observability
A remote scan or MPP task MUST be cancellable, idempotent or replayable, and
versioned. Failed tasks MUST be retried or re-planned from the fixed snapshot.
Partial remote results MUST NOT be concatenated with fallback results unless the
protocol proves disjoint, replay-safe ownership. Plans, snapshot identity,
selected capabilities, split counts, fallback reason, retries, bytes, and runtime
statistics MUST be observable through EXPLAIN, execution diagnostics, or
structured logs without exposing credentials.

## Architecture Boundaries

- TiDB MAY embed the External Metadata Planner initially, but the planner output
  MUST be independent of TiFlash implementation details and table-format SDKs.
- Each component SHOULD keep external-table code behind a package/module boundary.
  Native code paths SHOULD depend on generic contracts, capability interfaces, or
  adapters. If a native path directly integrates provider code, the design record
  MUST state why that trade-off is preferable and how the dependency is bounded.
- Each table-format adapter MUST own its catalog, snapshot, metadata, partition,
  delete, and schema-evolution translation behind the shared external-scan
  contract.
- TiFlash MUST consume a versioned Iceberg scan contract and MUST reuse its
  existing object-storage and columnar execution infrastructure where possible.
- TiKV MUST NOT become the default Iceberg file-scan worker or receive a full
  materialized copy of the lake. CDC or ETL materialization is allowed only for
  explicitly selected hot or strong-consistency workloads.
- The existing TiDB Iceberg reader MAY remain as a migration and compatibility
  fallback until TiFlash coverage is complete. It MUST NOT remain an accidental
  second primary execution path.
- Mixed-query plans MUST keep large joins and aggregations in MPP whenever the
  cost model and capabilities support it. Large independent datasets MUST NOT be
  pulled into TiDB solely to join there.

## Quality Gates

1. Before implementation, the spec MUST define user scenarios, non-goals,
   consistency semantics, capability negotiation, fallback behavior, and
   measurable success criteria.
2. Before merging a contract change, the descriptor/protocol MUST be versioned,
   documented, tested for backward compatibility, and reviewed by owners of both
   TiDB and TiFlash when both components are affected.
3. Before enabling a new execution path by default, the existing TiDB reader
   MUST provide a semantic comparison baseline, native SQL regressions MUST pass,
   and failure injection MUST verify cancellation and retry safety.
4. Performance claims MUST include workload shape, data distribution, statistics
   state, node count, object-store behavior, and enough repeated measurements to
   distinguish cold and warm runs.
5. Every repository review MUST identify whether native paths load external-table
   code. The default is isolation, but a documented professional-judgment exception
   is allowed when it improves compatibility, performance, or maintainability. The
   review must identify imports, linkage, feature gates, tests, and rollback impact.
6. Cleanup is part of completion. Temporary worktrees, generated binaries,
   credentials, benchmark data, and stale compatibility shims MUST be removed or
   documented before a task is closed.

## Governance

This constitution governs architecture planning and implementation for the
TiLake TiDB–TiFlash–Iceberg integration. A change that conflicts with a
principle MUST document the conflict, affected behavior, evidence, migration
plan, and explicit owner approval in the feature artifacts before implementation.

Amendments MUST update this file, increment the semantic version, record the
reason in the Sync Impact Report, and update affected specs and plans. A MAJOR
version removes or redefines a principle, a MINOR version adds a principle or
materially expands governance, and a PATCH version clarifies wording without
changing obligations. Every implementation review MUST check this constitution
and record any justified exception. The project owner and component owners
review governance at each architecture milestone.

**Version**: 1.2.1 | **Ratified**: 2026-12-19 | **Last Amended**: 2026-12-19
