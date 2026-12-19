# Cross-Repository Boundary and Delivery Plan

This document defines repository ownership, change order, compatibility gates, and
rollback boundaries for Iceberg execution through TiFlash MPP. It complements
[plan.md](./plan.md), which describes the implementation phases and technical
context.

## Scope

The first release spans TiDB, the shared tipb protocol, and TiFlash. TiKV and PD
remain unchanged for Iceberg scanning in V0 and V1. Any later TiKV, PD, or CDC
change requires a separate compatibility contract and evidence that the existing
interfaces cannot satisfy the requirement.

Every component keeps external-table behavior behind an explicit adapter, module,
or versioned protocol boundary. Native TiDB, TiFlash, TiKV, and PD paths remain
usable without loading provider SDKs or external readers.

## Ownership Matrix

| Repository or component | Owns | Does not own |
| --- | --- | --- |
| TiDB (`tidb4iceberg`) | SQL entry, authorization, snapshot binding, format adapter registry, descriptor production, cost and capability routing, task lifecycle, fallback, diagnostics, semantic baseline | TiFlash implementation details, provider SDK objects in generic APIs, direct worker file decoding |
| tipb | Versioned format-neutral `ExternalScan` protocol, compatibility rules, generated protocol surface | Catalog semantics, worker scheduling, provider-specific metadata |
| TiFlash | Descriptor validation, capability advertisement, native Parquet/Arrow scan, split execution, Filter/Project/Exchange/Join/Aggregate, worker retry and cancellation | SQL authorization, Catalog ownership, snapshot selection, TiDB planner policy |
| kvproto | MPP task/status messages only when the protocol contract proves they are required | Iceberg catalog and file-scan semantics by default |
| TiKV | Native transactional and hot-row reads | Iceberg file scanning or a default materialized lake copy |
| PD | Existing topology and health services | Iceberg metadata, scan planning, or provider credentials |

The generic contracts are `ExternalTableFormat`, `ExternalSnapshotBinding`,
`ExternalScanDescriptor`, and `FormatAdapterCapability`. Iceberg owns its
catalog, snapshot, manifest, partition, delete, and schema-evolution translation
behind those contracts.

## Change Order

Changes land in this order so each consumer can reject unknown contracts safely.

1. Freeze the descriptor, protocol version, adapter boundary, capability model,
   and compatibility window with TiDB and TiFlash owners.
2. Land the tipb protocol and generated-code compatibility checks.
3. Land the TiFlash consumer and capability gate. Unsupported versions, formats,
   profiles, or splits fail before object-store reads.
4. Land the TiDB producer, planner routing, authorization checks, and fallback.
5. Run semantic, native, failure, and performance gates before enabling a route by
   default.

TiDB remains the selected execution path while the TiFlash capability gate is
closed. The existing TiDB reader remains a semantic oracle and migration fallback
until the native TiFlash path passes the release gates.

## Compatibility and Versioning

- The descriptor has an explicit version and format identifier.
- A worker advertises descriptor versions, formats, profiles, and scan
  capabilities before dispatch.
- Producers must remain compatible with the oldest worker version in the
  rollout window.
- Unknown required fields, unsupported capabilities, invalid snapshot bindings,
  malformed splits, and missing resource limits fail before remote reads.
- Protocol changes require generated-code checks and a backward-compatibility
  test in both producer and consumer repositories.
- Credentials and short-lived tokens never appear in descriptors, plans,
  diagnostics, or structured logs.

## Mandatory Development Method

Each change follows contract-first development and a vertical slice. The author
writes or updates the contract and acceptance checks before implementation, then
lands the smallest end-to-end slice through the owning repositories.

The required method is as follows.

1. Define the typed contract, owner, compatibility window, and rollback boundary.
2. Add validation and failure tests before expanding the execution path.
3. Keep repository-local ownership explicit and use adapters at format and native
   boundaries.
4. Preserve backward compatibility and keep new routes behind a capability gate.
5. Prove correctness before claiming performance. Measure balanced, skewed, tiny,
   cold, warm, and missing-statistics workloads where relevant.
6. Record operational evidence for snapshots, capabilities, split ownership,
   retries, cancellation, fallback, bytes, and resource limits.
7. Re-check native TiDB/TiFlash, TiKV, and PD behavior before release.

A deviation from this method requires a review record containing the reason,
compatibility impact, affected tests, release gate, and rollback plan.

## Native-Path Isolation

External-table code must remain isolated from native functionality by default.
Native paths must continue to build and run without provider SDKs or external
readers. A narrow native integration is allowed only when compatibility,
performance, or maintainability evidence justifies it. The design record must
identify imports, linkage, feature gates, tests, and rollback impact, and the
integration must remain behind the smallest practical boundary.

## CI and Release Gates

The cross-repository matrix records the exact commit SHA for tipb, TiDB,
TiFlash, kvproto, TiKV, and PD. It must verify protocol generation, descriptor
contract tests, TiFlash source and capability checks, and unchanged TiKV/PD
baseline metadata.

Before enabling native TiFlash execution, the following evidence is required.

- Existing TiDB Iceberg results match the fixed-snapshot semantic baseline.
- Native TiDB SQL regression checks pass alongside Iceberg checks.
- TiFlash validates descriptors and capabilities before object-store reads.
- Split retry, cancellation, partial-output discard, and full-query fallback
  preserve rows without duplication or loss.
- Delete files, schema evolution, nulls, time zones, and missing statistics meet
  the declared conformance scope.
- Mixed joins and aggregations keep large inputs in MPP when capabilities and
  cost support it, while exposing separate TiKV read points and Iceberg snapshot
  identity.
- Performance evidence states workload shape, distribution, statistics, worker
  count, object-store behavior, and cold or warm state.
- Credential redaction and rollback checks pass.

## Rollback Boundaries

The capability gate is the primary rollback switch. If a worker, descriptor
version, format adapter, or semantic feature is unsupported, TiDB selects the
existing reader before remote reads begin. A failed remote attempt discards
partial output before retry or full-query fallback. Fallback results are never
concatenated with an incomplete remote attempt.

Protocol changes roll back by keeping the previous descriptor version enabled.
TiFlash consumer changes roll back independently because the producer retains the
TiDB reader path. TiDB planner changes roll back by disabling the external MPP
route while preserving native TiKV, native TiFlash, and existing Iceberg reads.
TiKV and PD remain outside the rollback surface for V0 and V1.

## Completion and Cleanup

A task is complete only after its required evidence is recorded, temporary
worktrees and generated binaries are removed or documented, and credentials,
benchmark data, and stale compatibility shims are absent from the deliverable.
