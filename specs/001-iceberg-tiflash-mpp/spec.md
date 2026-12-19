# Feature Specification: Iceberg Queries on TiFlash MPP

**Feature Branch**: `001-iceberg-tiflash-mpp`

**Created**: 2026-12-19

**Status**: Draft

**Input**: User description: "重构全局架构，让 TiDB 负责统一 SQL 控制面，让 TiFlash MPP workers 直接并行扫描 Iceberg 对象存储并完成主要计算，TiKV 保持事务和热数据职责。请使用 Spec Kit 完整规划。"

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Run an Iceberg query through distributed TiFlash execution (Priority: P1)

As an analyst, I want a read-only query over an Iceberg table to use the available
TiFlash MPP workers for scanning and computation so that large historical queries
do not require one TiDB process to read and decode the complete lake dataset.

**Why this priority**: Iceberg-only analytical queries are the primary value of the
new architecture and establish the smallest useful end-to-end slice.

**Independent Test**: Register an Iceberg table with multiple data files, run a
filter/project query, and verify that the result matches the existing TiDB reader
while execution evidence shows work distributed to eligible TiFlash workers.

**Acceptance Scenarios**:

1. **Given** an Iceberg table with a fixed readable snapshot and multiple splits,
   **When** an authorized user runs a supported SELECT with filter and projection,
   **Then** TiDB selects the Iceberg MPP path, TiFlash workers read disjoint splits,
   and the returned rows match the semantic baseline.
2. **Given** the same query is executed twice against an unchanged snapshot,
   **When** the worker count or split assignment differs,
   **Then** both executions return the same ordered-independent row set and values.
3. **Given** a query reads an empty snapshot or all files are pruned,
   **When** the query completes,
   **Then** it returns the correct empty result without starting unnecessary work.

### User Story 2 - Preserve explicit snapshot and mixed-query consistency (Priority: P1)

As a data engineer, I want every Iceberg worker in a query to use one explicit
snapshot and want mixed TiKV/Iceberg queries to expose their consistency model so
that results are explainable when hot and historical data are joined.

**Why this priority**: Separate TiKV MVCC and Iceberg snapshot timelines are the
main correctness boundary in the proposed global architecture.

**Independent Test**: Change an Iceberg table between query starts, join it with a
TiKV table, and verify that the query records the selected snapshot, TiKV read
timestamp, and declared consistency mode.

**Acceptance Scenarios**:

1. **Given** a query starts while a newer Iceberg snapshot is being committed,
   **When** the query is planned,
   **Then** one snapshot ID is bound and every split uses that ID.
2. **Given** a mixed TiKV/Iceberg query has no CDC watermark or materialized
   consistency contract,
   **When** the query is explained or executed,
   **Then** the system identifies the two read points separately and does not claim
   cross-engine strong consistency.
3. **Given** a mixed query can keep a large join or aggregation in MPP,
   **When** the cost and capabilities permit that plan,
   **Then** the plan avoids pulling both large inputs into TiDB solely to join them.

### User Story 3 - Handle unsupported capabilities and worker failures safely (Priority: P1)

As an operator, I want unsupported scans and worker failures to fall back or retry
without corrupting results, so that enabling the new path does not make queries
less reliable than the current reader.

**Why this priority**: A distributed external scan is only deployable when failures
are safe and behavior remains correct during partial capability coverage.

**Independent Test**: Inject unsupported predicates, unavailable workers,
mid-scan cancellation, and split retry events, then compare the result with a
fresh execution from the fixed snapshot.

**Acceptance Scenarios**:

1. **Given** a query uses an Iceberg capability unavailable on the selected TiFlash
   workers, **When** planning finishes,
   **Then** the system either selects a supported plan or invokes the existing TiDB
   reader fallback with an explicit reason.
2. **Given** a worker fails before its split is committed, **When** the task manager
   retries the split,
   **Then** the replacement worker reads the same snapshot and no rows are lost or
   duplicated.
3. **Given** a worker has emitted partial output and then fails,
   **When** fallback is required,
   **Then** the system replays the affected work from a known boundary and never
   concatenates overlapping partial output with fallback output.
4. **Given** the client cancels a query,
   **When** cancellation reaches the coordinator,
   **Then** all scan and exchange tasks stop within the configured cancellation
   deadline and no background task remains active.

### User Story 4 - Keep native TiDB and hot-data workloads unchanged (Priority: P2)

As an existing TiDB user, I want native TiKV and native TiFlash replica queries to
retain their existing plans, privileges, and results while Iceberg MPP support is
introduced.

**Why this priority**: The architecture refactor must not trade existing OLTP or
native analytical behavior for Iceberg support.

**Independent Test**: Run paired native-table and Iceberg-table SQL suites, compare
native plans and results before and after the feature, and exercise existing role,
privilege, transaction, and read-only checks.

**Acceptance Scenarios**:

1. **Given** a query references only native tables,
   **When** Iceberg MPP support is enabled,
   **Then** the query uses the existing TiKV or native TiFlash route with no
   Iceberg-specific authorization or scan behavior.
2. **Given** a user lacks a table or column privilege,
   **When** the query references an Iceberg table or a mixed query,
   **Then** authorization fails before remote scan work starts and no credential is
   exposed in diagnostics.
3. **Given** the same statement is prepared and executed after the Iceberg current
   snapshot changes,
   **When** statement semantics require a rebind,
   **Then** the execution uses the documented snapshot policy and preserves the
   existing native prepared-statement behavior.

### Edge Cases

- A snapshot contains position deletes, equality deletes, schema evolution, null
  bounds, transformed partitions, or malformed statistics.
- Metadata lists duplicate, missing, or overlapping split ownership.
- The table has fewer files than eligible workers, many tiny files, or one highly
  skewed file.
- Object storage is slow, temporarily unavailable, returns a changed object, or
  rejects a worker credential.
- A worker reports a capability version older than the descriptor version.
- A query has zero projected columns, an empty build side, a null join key, or a
  runtime filter that arrives after scan planning.
- TiKV and Iceberg have different commit times and no usable CDC watermark.
- The coordinator, exchange, or result stream fails after some tasks complete.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The system MUST keep TiDB as the unified SQL entry point and control
  plane for parsing, authorization, optimization, routing, task lifecycle, and
  final result delivery.
- **FR-002**: The system MUST keep TiKV as the transactional and hot-row storage
  layer and MUST NOT make it the default worker for full Iceberg file scans.
- **FR-003**: The system MUST bind one explicit Iceberg snapshot and schema identity
  for every worker participating in one query.
- **FR-004**: The system MUST produce a versioned scan descriptor containing table
  identity, snapshot identity, projected columns, SQL-safe predicates, split
  ownership, delete-file references, type mappings, and execution capabilities.
- **FR-005**: The system MUST allow TiFlash workers to read assigned Iceberg data
  and delete files directly from configured object storage using existing secure
  storage infrastructure.
- **FR-006**: The system MUST ensure split ownership is disjoint or provide a
  deduplication contract that produces each logical row exactly once.
- **FR-007**: The system MUST support a first release scope of read-only Iceberg
  Scan, Filter, and Project with fixed snapshots before enabling broader pushdown.
- **FR-008**: The system MUST keep filter, projection, null, type, timezone,
  partition-transform, schema-evolution, and delete-file semantics equivalent to
  the existing TiDB Iceberg reader for supported operations.
- **FR-009**: The optimizer MUST use estimates, query shape, resource limits, and
  worker capabilities to choose TiKV, native TiFlash, Iceberg TiFlash MPP, or a
  mixed plan.
- **FR-010**: Mixed plans MUST keep large joins and aggregations in MPP when the
  selected capabilities and cost model support that choice.
- **FR-011**: Mixed plans MUST record TiKV read timestamp, Iceberg snapshot ID, and
  declared consistency mode separately and MUST NOT claim cross-engine strong
  consistency without a defined CDC watermark or materialization contract.
- **FR-012**: The coordinator MUST negotiate descriptor and worker capability
  versions before dispatching a remote scan.
- **FR-013**: Every remote scan task MUST support cancellation, bounded retries,
  fixed-snapshot replay, and explicit terminal status.
- **FR-014**: Fallback to the existing TiDB reader MUST be available for unsupported
  capabilities or unavailable workers until TiFlash coverage is complete.
- **FR-015**: Fallback and retry MUST prevent overlapping partial results from being
  returned twice and MUST never combine results from different Iceberg snapshots.
- **FR-016**: The system MUST expose the selected route, snapshot ID, capability
  versions, split count, worker count, fallback reason, retry count, bytes, and
  relevant runtime statistics in explain or execution diagnostics.
- **FR-017**: Authorization MUST complete before remote scan work begins, and
  diagnostics MUST never expose storage credentials or secret material.
- **FR-018**: Native TiKV and native TiFlash query behavior MUST remain unchanged
  when a statement does not reference Iceberg.
- **FR-019**: The system MUST provide semantic comparison fixtures between the
  existing TiDB reader and the TiFlash MPP path for supported read-only queries.
- **FR-020**: The system MUST provide resource controls for metadata work, split
  concurrency, object-store requests, memory, network, and task lifetime.
- **FR-021**: The system MUST define compatibility behavior when a worker cannot
  consume a newer descriptor version, including safe rejection or downgrade.
- **FR-022**: The system MUST preserve a documented migration path from the TiDB
  reader fallback to TiFlash as the primary Iceberg data plane.
- **FR-023**: The shared external-scan contract MUST identify a table format and
  carry format-neutral snapshot, schema, projection, predicate, split, capability,
  resource, and failure fields without exposing a format SDK object.
- **FR-024**: Each table-format adapter MUST own catalog resolution, snapshot and
  version semantics, metadata and partition translation, delete semantics, schema
  evolution, and format-specific capability reporting behind the shared contract.
- **FR-025**: Adding a second table format MUST NOT require changes to generic SQL
  planner, executor, MPP task lifecycle, cancellation, retry, or result-streaming
  interfaces when that format satisfies the shared contract.
- **FR-026**: The coordinator MUST negotiate format and contract capabilities
  independently, and MUST reject or use a provider-specific fallback when a worker
  lacks the selected format capability.
- **FR-027**: The project MUST define repository ownership for TiDB, TiFlash,
  TiKV, PD, and the shared protocol repository, including change order, CI gates,
  rollback boundaries, and the repositories that remain unchanged for each phase.
- **FR-028**: TiKV and PD MUST NOT be changed for Iceberg data scanning in the first
  release unless a concrete capability or topology dependency is demonstrated and
  covered by an approved compatibility plan.
- **FR-029**: Each component SHOULD keep external-table implementation behind an
  explicit adapter, module, or protocol boundary. A native integration MAY be used
  when professional judgment shows it improves compatibility, performance, or
  maintainability, and the exception is documented with bounded impact.
- **FR-030**: Cross-component tests MUST record whether native paths import, link,
  initialize, or dispatch external-table code. When an exception is used, tests
  MUST cover its boundary, capability gate, native behavior, and rollback impact.

### Non-Goals for the first release

- Iceberg writes, transactions, compaction, or commit coordination.
- Full cross-engine serializable consistency between TiKV MVCC and Iceberg.
- Making TiKV a lake scan worker or materializing the whole Iceberg lake into TiKV.
- Independent deployment of the Metadata Planner as a separate service.
- Advanced cost-based mixed joins before the Iceberg-only read path is validated.

### Key Entities

- **External Table Format**: A registered format kind such as Iceberg, with a
  provider adapter that translates its metadata and version semantics.
- **External Snapshot Binding**: The format-neutral immutable read identity for one
  table reference, with a format-specific payload hidden behind the adapter.
- **External Scan Descriptor**: The shared descriptor envelope containing format
  kind, binding identity, projection, predicates, splits, capabilities, resources,
  and failure policy. Its payload MUST remain independent of a provider SDK.
- **Format Adapter Capability**: The format-specific semantic and protocol
  features advertised by a provider adapter, including delete and schema support.
- **Iceberg Snapshot Binding**: The Iceberg specialization of External Snapshot Binding. It contains the immutable table, snapshot ID, and schema identity,
  and consistency metadata selected for one query.
- **Iceberg Scan Descriptor**: The Iceberg specialization of External Scan Descriptor that tells workers what data and semantics to execute, including projection, predicates, splits, deletes, and capabilities.
- **Scan Split**: A replayable unit of file or row-group work with ownership,
  snapshot identity, and completion status.
- **Worker Capability**: The advertised descriptor version, format capabilities,
  semantic coverage, resource limits, and execution features of one TiFlash worker.
- **MPP Query Task**: The coordinator-owned lifecycle for scan, exchange, join,
  aggregation, cancellation, retry, and result streaming.
- **Consistency Context**: The separate TiKV read timestamp, Iceberg snapshot ID,
  CDC watermark when available, and declared mixed-query consistency mode.
- **Fallback Decision**: A recorded reason and boundary for using the existing
  TiDB Iceberg reader instead of, or after, the TiFlash MPP path.
- **Execution Evidence**: Explain and runtime information needed to verify route,
  capabilities, splits, retries, bytes, timing, and correctness investigations.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: For the supported read-only scope, 100% of semantic comparison
  fixtures produce identical row sets, values, nulls, and errors between the
  TiDB reader and TiFlash MPP paths.
- **SC-002**: For a multi-file Iceberg query with at least four eligible workers,
  the execution evidence shows at least four disjoint scan assignments when the
  scheduler has at least four configured split units and no worker is excluded by
  capability or health.
- **SC-003**: For Iceberg-only queries whose data volume exceeds the configured
  MPP threshold, TiDB receives result streams whose in-flight buffer stays within
  the configured coordinator result-buffer limit and does not materialize the full
  input datasets for final filtering, joining, or aggregation.
- **SC-004**: Every query has exactly one recorded Iceberg snapshot ID per bound
  table, and no successful query reports rows from more than that snapshot.
- **SC-005**: In failure-injection tests, cancellation leaves no active remote task
  after the configured deadline, and retry or fallback returns the same result as
  a fresh fixed-snapshot execution.
- **SC-006**: Unsupported capability tests select an explicit fallback or rejection
  before remote data work, with 100% of cases reporting a reason in diagnostics.
- **SC-007**: Native TiDB regression suites and paired privilege, transaction,
  prepared-statement, and ROLLUP checks pass with Iceberg MPP support enabled.
- **SC-008**: On a documented multi-worker benchmark, increasing eligible workers
  from one to four reduces scan wall time for a sufficiently large, balanced table
  without exceeding configured object-store, memory, and network limits.
- **SC-009**: Mixed-query plans expose separate TiKV and Iceberg consistency points
  in explain or diagnostics, and no test claims cross-engine strong consistency
  without a declared watermark or materialization contract.
- **SC-010**: No integration, log, explain, or error output contains object-storage
  credentials, bearer tokens, secret-file contents, or equivalent secret material.
- **SC-011**: A second-format conformance adapter can produce a valid shared
  descriptor and capability response without changes to generic planner, executor,
  MPP task, cancellation, retry, or result-streaming interfaces.
- **SC-012**: Every implementation phase identifies changed and unchanged
  repositories, passes the declared repository-specific CI gates, and can be
  rolled back without leaving incompatible protocol versions deployed.
- **SC-013**: Native TiDB, TiFlash, TiKV, and PD test suites pass with external
  table capability disabled. Dependency/import/linkage inspection records native
  path isolation by default, and every professional-judgment exception has a
  documented boundary, test result, and rollback impact.

## Assumptions

- TiFlash has secure access to the configured object-storage protocols and can
  reuse its existing remote-storage and columnar execution infrastructure.
- The current TiDB Iceberg reader remains available as a semantic baseline and
  migration fallback during the first releases.
- TiFlash connector and worker changes will be made in a TiFlash repository or
  through an agreed cross-repository protocol owned by both component teams.
- A second format will initially be validated with a mock or conformance adapter
  to prove generic planner and task interfaces do not change.
- The first implementation targets read-only SELECT statements and fixed
  snapshots for Iceberg. The shared contract remains format-neutral, while writes
  and commit coordination remain separate work for every format.
- TiDB, TiFlash, TiKV, PD, and the shared protocol repository may release on
  different schedules, so compatibility windows and rollback order are explicit.
- TiDB can initially discover TiFlash endpoints through existing topology APIs and
  obtain format capabilities through a worker handshake, avoiding PD changes until
  a demonstrated topology or resource requirement needs them.
- The Metadata Planner may initially run inside the TiDB coordinator.
- Existing TiDB privilege, role, transaction, read-only, prepared-statement, and
  native TiFlash routing rules remain authoritative.
- Benchmark conclusions will identify cold/warm object-store state, data shape,
  statistics availability, worker count, and split distribution.
