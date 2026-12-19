---

description: "Actionable task list for Iceberg Queries on TiFlash MPP"
---

# Tasks: Iceberg Queries on TiFlash MPP

**Input**: Design documents from `specs/001-iceberg-tiflash-mpp/`

**Prerequisites**: `plan.md`, `spec.md`, `research.md`, `data-model.md`,
`contracts/`, and `quickstart.md`

**Tests**: Test tasks are included because the specification requires semantic,
contract, native-regression, failure-injection, and performance evidence.

**Organization**: Tasks are grouped by user story to keep each increment
independently testable after the foundational protocol is available.

## Phase 1: Setup (Shared Infrastructure)

**Purpose**: Establish the repositories, protocol ownership, and reproducible
validation inputs without changing query behavior.

- [ ] T001 Record the TiDB baseline commit, current Iceberg regression package, and native regression package in `specs/001-iceberg-tiflash-mpp/quickstart.md`
- [ ] T002 [P] Document the TiFlash checkout location, branch, build preset, and test prerequisites in `specs/001-iceberg-tiflash-mpp/plan.md`
- [ ] T003 [P] Add the Iceberg MPP feature artifact paths and review ownership to `specs/001-iceberg-tiflash-mpp/README.md`
- [ ] T004 Freeze tipb descriptor ownership and conditional kvproto task/status ownership plus compatibility release sequence in `specs/001-iceberg-tiflash-mpp/repo-boundary.md`

---

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: Define the typed model, protocol, consistency, capability, and
observability foundations required by all user stories.

**⚠️ CRITICAL**: No user story implementation can begin until this phase passes
contract review and the TiDB semantic baseline is captured.

- [ ] T005 Define `IcebergSnapshotBinding` using `data-model.md` fields `IcebergSnapshotBinding.catalog_name`, `IcebergSnapshotBinding.namespace`, `IcebergSnapshotBinding.table_name`, `IcebergSnapshotBinding.table_uuid`, `IcebergSnapshotBinding.snapshot_id`, `IcebergSnapshotBinding.schema_id`, `IcebergSnapshotBinding.consistency_mode`, `IcebergSnapshotBinding.tikv_read_ts`, and `IcebergSnapshotBinding.cdc_watermark` in `pkg/externaltable/scanapi/descriptor.go`
- [ ] T006 Define `IcebergScanDescriptor` using `data-model.md` fields `IcebergScanDescriptor.protocol_version`, `IcebergScanDescriptor.query_id`, `IcebergScanDescriptor.fragment_id`, `IcebergScanDescriptor.binding`, `IcebergScanDescriptor.projected_columns`, `IcebergScanDescriptor.predicate`, `IcebergScanDescriptor.splits`, `IcebergScanDescriptor.delete_files`, `IcebergScanDescriptor.storage_profile_ref`, `IcebergScanDescriptor.runtime_filter_policy`, and `IcebergScanDescriptor.resource_limits` in `pkg/externaltable/scanapi/descriptor.go`
- [ ] T007 [P] Define `IcebergScanSplit` using `data-model.md` fields `IcebergScanSplit.split_id`, `IcebergScanSplit.file_uri`, `IcebergScanSplit.file_format`, `IcebergScanSplit.byte_range`, `IcebergScanSplit.row_group_ids`, `IcebergScanSplit.file_size_bytes`, `IcebergScanSplit.file_record_count`, `IcebergScanSplit.partition_values`, and `IcebergScanSplit.owner_attempt` in `pkg/externaltable/scanapi/descriptor.go`
- [ ] T008 [P] Define `WorkerCapability` using `data-model.md` fields `WorkerCapability.worker_id`, `WorkerCapability.descriptor_versions`, `WorkerCapability.supported_formats`, `WorkerCapability.delete_modes`, `WorkerCapability.schema_evolution`, `WorkerCapability.max_concurrent_splits`, `WorkerCapability.object_store_profiles`, and `WorkerCapability.health_state` in `pkg/externaltable/scanapi/capability.go`
- [ ] T009 [P] Define `MPPQueryTask` states and invariants from `data-model.md` in `pkg/externaltable/scanapi/task.go`
- [ ] T010 [P] Define `ExecutionEvidence` fields from `data-model.md` in `pkg/externaltable/scanapi/evidence.go`
- [ ] T011 Add the versioned Iceberg specialization messages described by `contracts/iceberg-scan-descriptor.md` to the shared TiDB/TiFlash protobuf repository at `proto/iceberg_scan.proto`
- [ ] T012 Add contract validation for descriptor version, credential redaction, snapshot identity, disjoint split ownership, and capability negotiation in `pkg/externaltable/scanapi/descriptor_test.go` and `pkg/externaltable/scanapi/capability_test.go`
- [ ] T013 [P] Add consistency and failure contract tests for `snapshot_at_start`, `cdc_watermark`, `materialized_strong`, retry, cancellation, and fallback semantics in `pkg/externaltable/scanapi/task_test.go`
- [ ] T014 Capture baseline result sets, errors, snapshot IDs, file counts, and native SQL plans required by `quickstart.md` in `pkg/executor/test/showtest/iceberg_scan_test.go`
- [ ] T015 Add an explicit Iceberg MPP capability gate interface to `pkg/externaltable/scanapi/scan.go` without changing the default TiDB reader route

- [ ] T052 Define format-neutral `ExternalTableFormat`, `ExternalSnapshotBinding`, and `ExternalScanDescriptor` using `data-model.md` fields `ExternalTableFormat.format_kind`, `ExternalTableFormat.adapter_version`, `ExternalTableFormat.capability_namespace`, `ExternalSnapshotBinding.format`, `ExternalSnapshotBinding.table_identity`, `ExternalSnapshotBinding.version_identity`, `ExternalSnapshotBinding.schema_identity`, `ExternalSnapshotBinding.format_payload`, `ExternalSnapshotBinding.consistency_mode`, `ExternalScanDescriptor.format`, `ExternalScanDescriptor.binding`, `ExternalScanDescriptor.projection`, `ExternalScanDescriptor.predicate`, `ExternalScanDescriptor.splits`, `ExternalScanDescriptor.capabilities`, `ExternalScanDescriptor.resource_limits`, and `ExternalScanDescriptor.failure_policy` in `pkg/externaltable/scanapi/descriptor.go`
- [ ] T053 [P] Define `FormatAdapterCapability` using `data-model.md` fields `FormatAdapterCapability.format_kind`, `FormatAdapterCapability.format_version`, `FormatAdapterCapability.supported_semantics`, `FormatAdapterCapability.translation_features`, and `FormatAdapterCapability.fallback_kind` in `pkg/externaltable/scanapi/capability.go`
- [ ] T054 Define the provider adapter registration and lifecycle interface in `pkg/externalformat/adapter.go`, including catalog binding, version semantics, metadata/split translation, capability reporting, and provider-specific fallback
- [ ] T055 Add format-neutral SQL DAG/ExternalScan messages to `tipb/proto/external_scan.proto`; add kvproto MPP task/status messages only if the capability handshake requires them, and link both decisions to `contracts/external-scan-descriptor.md`
- [ ] T056 [P] Add a mock second-format conformance adapter and verify that generic planner, executor, MPP task, cancellation, retry, and result-streaming interfaces do not change in `pkg/externalformat/conformance_test.go`
- [ ] T057 Update Iceberg descriptor, consistency, and failure contract tests to exercise the generic adapter envelope and Iceberg-specific payload in `pkg/icebergcatalog/descriptor_test.go` and `pkg/externaltable/scanapi/task_test.go`

- [ ] T058 [P] Build the cross-repository ownership matrix, branch naming, commit order, CI gates, and rollback sequence from `repo-boundary.md` in `specs/001-iceberg-tiflash-mpp/repo-boundary.md`
- [ ] T059 [P] Add tipb backward/forward DAG compatibility and generated-code reproducibility checks, plus conditional kvproto MPP task/status compatibility checks, in the selected protocol repositories
- [ ] T060 Add TiDB-to-TiFlash capability handshake and existing PD-backed endpoint discovery evidence without changing PD or TiKV behavior in `pkg/store/copr/mpp_probe.go`, `pkg/store/copr/batch_coprocessor.go`, and `pkg/externaltable/scanapi/capability.go`
- [ ] T061 [P] Add TiFlash worker capability advertisement and format-neutral descriptor rejection tests in `tiflash/dbms/src/Flash/Mpp/MPPTaskManager.cpp`, `tiflash/dbms/src/Flash/Coprocessor/IcebergScan.cpp`, and `tiflash/dbms/src/Flash/Coprocessor/tests/gtest_iceberg_scan_descriptor.cpp`
- [ ] T062 [P] Run unchanged TiKV and PD baseline suites and record evidence that the first-release Iceberg path adds no TiKV/PD data-plane dependency in `specs/001-iceberg-tiflash-mpp/quickstart.md`
- [ ] T063 Define the cross-repository feature flag, protocol compatibility window, and rollback disable sequence in `pkg/config`, `tiflash/dbms/src/Flash/Coprocessor`, and `specs/001-iceberg-tiflash-mpp/repo-boundary.md`
- [ ] T064 Add an integrated matrix job for protocol, TiDB, TiFlash, TiKV, and PD gates with exact commit SHAs in `.github/workflows/iceberg-tiflash-mpp.yml`
- [ ] T065 Enforce the mandatory development method from `repo-boundary.md` in task review templates and cross-repository change records in `specs/001-iceberg-tiflash-mpp/repo-boundary.md`
- [ ] T066 [P] Add native-path boundary tests for TiDB, TiFlash, TiKV, and PD with external-table capability disabled, including import/linkage/initialization inspection and any documented professional-judgment exception in `pkg/planner`, `pkg/executor`, `tiflash/dbms/src/Flash`, and the unchanged TiKV/PD baseline suites
- [ ] T067 Add adapter/module boundary review evidence recording whether provider SDKs and external readers are loaded by native paths, and documenting any professional-judgment exception in `specs/001-iceberg-tiflash-mpp/repo-boundary.md` and `specs/001-iceberg-tiflash-mpp/quickstart.md`

**Checkpoint**: Descriptor, capability, task, evidence, consistency contracts, and
baseline tests are reviewed and available to all story phases.

---

## Phase 3: User Story 1 - Distributed Iceberg Scan (Priority: P1) 🎯 MVP

**Goal**: Dispatch supported read-only Iceberg Scan + Filter + Project work to
TiFlash MPP workers and return semantically identical rows through TiDB.

**Independent Test**: Run the quickstart semantic baseline and multi-worker scan
sections against a fixed multi-file snapshot. Compare row values, nulls, errors,
snapshot ID, split ownership, and route evidence.

### Tests for User Story 1

- [ ] T016 [P] [US1] Add descriptor generation tests for fixed snapshot, projected columns, safe predicates, split ordering, partition values, and storage-profile redaction in `pkg/icebergcatalog/descriptor_test.go`
- [ ] T017 [P] [US1] Add TiDB planner tests that select Iceberg MPP only when the capability gate passes and retain the existing reader otherwise in `pkg/planner/core/external_scan_test.go`
- [ ] T018 [P] [US1] Add TiFlash descriptor parser and IcebergScan validation tests in `tiflash/dbms/src/Flash/Coprocessor/tests/gtest_iceberg_scan_descriptor.cpp`
- [ ] T019 [P] [US1] Add a TiFlash multi-worker Scan + Filter + Project full-stack scenario in `tiflash/tests/fullstack-test/mpp/iceberg_scan_filter_project.test`

### Implementation for User Story 1

- [ ] T020 [US1] Generate `IcebergScanDescriptor` from bound `ScanSource`, final projection, predicates, snapshot metadata, and estimates in `pkg/icebergcatalog/descriptor.go`
- [ ] T021 [US1] Add descriptor creation and capability selection to the external planner path in `pkg/planner/core/external_predicate.go` and `pkg/planner/core/external_scan.go`
- [ ] T022 [US1] Add EXPLAIN evidence for route, snapshot ID, protocol version, split count, and worker capability in `pkg/planner/core/explain.go`
- [ ] T023 [US1] Implement TiFlash Iceberg descriptor parsing and capability validation in `tiflash/dbms/src/Flash/Coprocessor/IcebergScan.cpp` and `tiflash/dbms/src/Flash/Coprocessor/IcebergScan.h`
- [ ] T024 [US1] Implement TiFlash Parquet split reading with existing object-storage credentials, random-access, read limiting, and cache infrastructure in `tiflash/dbms/src/Flash/Coprocessor/IcebergScanReader.cpp` and `tiflash/dbms/src/Flash/Coprocessor/IcebergScanReader.h`
- [ ] T025 [US1] Connect IcebergScan output to the existing TiFlash DAG pipeline and MPP result stream in `tiflash/dbms/src/Flash/Coprocessor/DAGStorageInterpreter.cpp` and `tiflash/dbms/src/Flash/Coprocessor/IcebergScan.cpp`
- [ ] T026 [US1] Add TiDB-to-TiFlash semantic comparison execution to `pkg/executor/test/showtest/iceberg_scan_test.go`

**Checkpoint**: A supported fixed-snapshot Iceberg Scan + Filter + Project query
runs on TiFlash MPP and matches the TiDB reader baseline.

---

## Phase 4: User Story 2 - Snapshot and Mixed Consistency (Priority: P1)

**Goal**: Make snapshot identity and mixed TiKV/Iceberg consistency explicit and
keep large mixed operations in MPP when supported.

**Independent Test**: Execute mixed queries across an Iceberg commit boundary and
inspect separate TiKV read timestamp, Iceberg snapshot ID, and consistency mode.

- [ ] T027 [P] [US2] Add snapshot-binding tests for concurrent commits, prepared statements, and schema identity in `pkg/icebergcatalog/scan_test.go`
- [ ] T028 [P] [US2] Add mixed-query EXPLAIN and consistency-context tests in `pkg/planner/core/external_scan_test.go`
- [ ] T029 [P] [US2] Add TiDB/TiFlash integration coverage for one Iceberg input and one native input in `pkg/executor/test/showtest/iceberg_scan_test.go` and `tiflash/tests/fullstack-test/mpp/iceberg_mixed_join.test`
- [ ] T030 [US2] Carry `IcebergSnapshotBinding` and consistency context through statement binding and plan construction in `pkg/planner/core/preprocess.go` and `pkg/planner/core/resolve/resolve.go`
- [ ] T031 [US2] Add mixed-plan route and consistency evidence to physical external scan plans in `pkg/planner/core/physical_plans.go` and `pkg/planner/core/explain.go`
- [ ] T032 [US2] Extend the cost model to compare TiKV, native TiFlash, Iceberg MPP, and mixed alternatives without pulling two large inputs into TiDB in `pkg/planner/core/external_scan.go` and the relevant join-cost files
- [ ] T033 [US2] Preserve snapshot and consistency context through TiFlash MPP task metadata in `tiflash/dbms/src/Flash/Mpp/MPPTask.cpp`, `tiflash/dbms/src/Flash/Mpp/MPPTaskManager.cpp`, and `tiflash/dbms/src/Flash/Coprocessor/IcebergScan.cpp`

**Checkpoint**: Mixed queries expose separate read points and use MPP for large
operations when the cost model and capabilities support that plan.

---

## Phase 5: User Story 3 - Failure, Retry, and Fallback (Priority: P1)

**Goal**: Make unsupported capabilities, worker failures, cancellation, and
fallback safe and observable.

**Independent Test**: Inject unsupported descriptors, worker loss before and after
partial output, cancellation, and object-store errors. Compare every successful
result with a fresh fixed-snapshot execution.

- [ ] T034 [P] [US3] Add capability rejection and explicit TiDB fallback tests in `pkg/planner/core/external_scan_test.go` and `pkg/executor/test/showtest/iceberg_scan_test.go`
- [ ] T035 [P] [US3] Add split retry, duplicate-completion, cancellation, and partial-output discard tests in `tiflash/dbms/src/Flash/Coprocessor/tests/gtest_iceberg_scan_failure.cpp`
- [ ] T036 [P] [US3] Add worker-loss and cancellation full-stack tests in `tiflash/tests/fullstack-test/fault-inject/iceberg_mpp_failure.test`
- [ ] T037 [US3] Add capability negotiation and fallback selection to TiDB external scan planning in `pkg/planner/core/external_scan.go`
- [ ] T038 [US3] Implement replayable split ownership, attempt status, retry bounds, and cancellation propagation in `tiflash/dbms/src/Flash/Mpp/IcebergSplitScheduler.cpp`, `tiflash/dbms/src/Flash/Mpp/IcebergSplitScheduler.h`, and `tiflash/dbms/src/Flash/Mpp/MPPTaskManager.cpp`
- [ ] T039 [US3] Reject overlapping partial results and record fallback/retry evidence in `pkg/executor/external_scan.go` and `pkg/externaltable/scanapi/evidence.go`
- [ ] T040 [US3] Add timeout, object-store retry exhaustion, and credential-profile errors with redacted diagnostics in `tiflash/dbms/src/Flash/Coprocessor/IcebergScanReader.cpp` and `pkg/icebergcatalog/storage.go`

**Checkpoint**: Failure injection proves no duplicate or missing rows, cancellation
leaves no active remote task, and fallback is explicit and replay-safe.

---

## Phase 6: User Story 4 - Native Compatibility and Governance (Priority: P2)

**Goal**: Ensure native TiKV/TiFlash queries, privileges, prepared statements,
and existing planner behavior remain unchanged.

**Independent Test**: Run paired native and Iceberg SQL suites with the feature
enabled, compare native plans/results, and exercise role, privilege, transaction,
read-only, and ROLLUP checks.

- [ ] T041 [P] [US4] Add paired native-table and Iceberg-table SQL checks for privilege, prepared statement, read-only, ROLLUP, and alias behavior in `pkg/executor/test/showtest/iceberg_scan_test.go`
- [ ] T042 [P] [US4] Add native TiFlash MPP regression coverage to `tiflash/tests/fullstack-test/mpp/iceberg_native_compatibility.test`
- [ ] T043 [US4] Keep Iceberg-specific dispatch behind explicit capability checks and verify native physical plans in `pkg/planner/core/physical_plans.go`, `pkg/planner/core/initialize.go`, and `pkg/planner/core/external_scan.go`
- [ ] T044 [US4] Add credential-redaction and authorization-before-remote-read tests in `pkg/planner/core/preprocess.go` tests and `tiflash/dbms/src/Flash/Coprocessor/tests/gtest_iceberg_scan_descriptor.cpp`
- [ ] T045 [US4] Run the relevant native TiDB regression package, Iceberg package, and TiFlash MPP suites and record evidence in `specs/001-iceberg-tiflash-mpp/quickstart.md`

**Checkpoint**: Native behavior remains unchanged and the new route satisfies
privilege and diagnostic governance gates.

---

## Phase 7: Polish & Cross-Cutting Concerns

**Purpose**: Performance evidence, documentation, cleanup, and release readiness.

- [ ] T046 [P] Add delete-file, schema-evolution, timezone, null, transformed-partition, and missing-statistics conformance fixtures in `pkg/executor/test/showtest/iceberg_scan_test.go` and `tiflash/tests/fullstack-test/mpp/iceberg_semantics.test`
- [ ] T047 [P] Add balanced, skewed, tiny-file, cold-object-store, warm-object-store, one-worker, and four-worker benchmark scripts in `tests/iceberg/tiflash_mpp_benchmark.py`
- [ ] T048 Add object-store, memory, network, metadata, split-concurrency, and task-lifetime resource controls in `pkg/config`, `pkg/icebergcatalog`, and `tiflash/dbms/src/Flash/Mpp/IcebergSplitScheduler.cpp`
- [ ] T049 Update `specs/001-iceberg-tiflash-mpp/quickstart.md`, `research.md`, and `plan.md` with measured results, known gaps, and migration status
- [ ] T050 Remove stale compatibility shims and temporary generated data only after the semantic, native, and failure gates pass, then record cleanup in `specs/001-iceberg-tiflash-mpp/quickstart.md`
- [ ] T051 Run the complete quickstart validation and archive descriptor, plan, test, performance, and redaction evidence under `specs/001-iceberg-tiflash-mpp/evidence/`

## Dependencies & Execution Order

### Phase Dependencies

- **Setup (Phase 1)**: No code dependencies. T004 requires component-owner review.
- **Foundational (Phase 2)**: Depends on Setup. T005–T015 block all user stories.
- **User Story 1 (Phase 3)**: Depends on Phase 2. It is the MVP path and uses the
format-neutral adapter boundary with Iceberg as the first provider.
- **User Story 2 (Phase 4)**: Depends on Phase 2 and the descriptor emitted by
  US1. Its TiKV/native route tests may run in parallel with US1.
- **User Story 3 (Phase 5)**: Depends on Phase 2 and the remote task path from
  US1. Contract tests may start after T012/T013.
- **User Story 4 (Phase 6)**: Depends on Phase 2 and can run in parallel with
  US1–US3, with final evidence after those paths integrate.
- **Polish (Phase 7)**: Depends on the desired story checkpoints and all release
  gates.

### User Story Dependencies

- **US1**: No story dependency after foundational contracts; MVP.
- **US2**: Uses US1 descriptor dispatch but is independently testable with the
  existing reader and native routes.
- **US3**: Uses US1 remote task lifecycle; failure contracts can be tested with
  mocked descriptors before the full connector is complete.
- **US4**: Independent native regression guard, then final integrated evidence.

### Parallel Opportunities

- T005–T010 can run in parallel across independent Go files after contract review.
- T016–T019 can run in parallel across TiDB and TiFlash test files.
- T027–T029 and T034–T036 can run in parallel after foundational contracts.
- T041–T044 can run in parallel because they target separate native and security
  checks.
- T046–T048 can run in parallel once the connector has a stable test entry point.

## Parallel Example: User Story 1

```text
T016 descriptor-generation tests
T017 TiDB capability-gate planner tests
T018 TiFlash descriptor parser tests
T019 multi-worker full-stack test
```

## Implementation Strategy

### MVP First (User Story 1 Only)

1. Complete Setup and Foundational phases.
2. Implement TiDB descriptor generation and capability evidence.
3. Implement TiFlash fixed-snapshot Scan + Filter + Project.
4. Run semantic comparison and native regression gates.
5. Keep the TiDB reader as fallback and stop for an MVP review.

### Incremental Delivery

1. Add explicit mixed-query consistency and cost routing in US2.
2. Add failure/retry/cancellation and fallback safety in US3.
3. Add native governance checks in US4.
4. Add deletes, schema evolution, resource controls, and performance evidence in
   Polish before broadening the default route.

### Traceability Summary

- **US1** covers FR-003–FR-008, FR-012, FR-016, FR-019, FR-023–FR-030, and SC-001–SC-004, SC-011–SC-013.
- **US2** covers FR-009–FR-011, FR-016, and SC-004, SC-009.
- **US3** covers FR-012–FR-016, FR-020–FR-022, and SC-005–SC-006.
- **US4** covers FR-001, FR-002, FR-017–FR-019 and SC-007, SC-010.
- **Polish** covers FR-008, FR-020, FR-022, FR-027–FR-030, and SC-008–SC-013.

## Requirements and Success-Criteria Traceability

| Requirement | Implementing tasks |
|---|---|
| FR-001 | T021, T043 |
| FR-002 | T043 |
| FR-003 | T005, T020, T027, T033 |
| FR-004 | T006, T011, T020, T023 |
| FR-005 | T024 |
| FR-006 | T007, T038 |
| FR-007 | T023, T024, T026 |
| FR-008 | T046 |
| FR-009 | T032 |
| FR-010 | T032, T033 |
| FR-011 | T030, T031, T033 |
| FR-012 | T008, T011, T037 |
| FR-013 | T013, T038 |
| FR-014 | T034, T037 |
| FR-015 | T039 |
| FR-016 | T022, T039 |
| FR-017 | T044 |
| FR-018 | T041, T043 |
| FR-019 | T014, T026, T045 |
| FR-020 | T048 |
| FR-021 | T011, T037 |
| FR-022 | T049, T050 |
| FR-023 | T052, T055 |
| FR-024 | T054, T057 |
| FR-025 | T054, T056 |
| FR-026 | T053, T055, T057 |
| FR-027 | T058, T059, T063, T064, T065 |
| FR-028 | T060, T062 |
| FR-029 | T066, T067 |
| FR-030 | T066, T067 |
| SC-001 | T026, T046 |
| SC-002 | T019, T047 |
| SC-003 | T019, T032 |
| SC-004 | T027, T033 |
| SC-005 | T035, T036 |
| SC-006 | T034 |
| SC-007 | T041, T042, T045 |
| SC-008 | T047 |
| SC-009 | T028, T031 |
| SC-010 | T044, T045 |
| SC-011 | T056 |
| SC-012 | T058, T059, T062, T063, T064, T065 |
| SC-013 | T062, T066, T067 |

## Notes

- Every task has a checkbox, sequential ID, exact path, and story label where
  required by the Spec Kit task format.
- TiFlash paths assume a separate checkout at `tiflash/`; the protocol path is
  the shared repository selected in T004 and is intentionally explicit in the
  foundational task. TiKV and PD paths are baseline gates in V0/V1, not new
  Iceberg data-plane implementations.
- No implementation task changes the default native or TiDB reader route before
  semantic and native gates pass.
