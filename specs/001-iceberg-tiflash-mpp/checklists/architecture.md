# Architecture Requirements Quality Checklist: Iceberg Queries on TiFlash MPP

**Purpose**: Unit-test the architecture requirements for completeness, clarity,
and safe cross-engine behavior. This checklist is reviewer-owned.
**Created**: 2026-12-19
**Feature**: [spec.md](../spec.md)

## Requirement Completeness

- [ ] CHK001 Is every control-plane responsibility assigned to TiDB and every
  physical Iceberg data-plane responsibility assigned to TiFlash?
- [ ] CHK002 Does the specification define the first-release scope separately from
  later delete, aggregate, mixed-join, and CDC phases?
- [ ] CHK003 Does every external contract entity have required fields, ownership,
  lifecycle, and validation rules?
- [ ] CHK004 Does the specification define what TiKV does and does not do for
  Iceberg data, including selective materialization boundaries?

## Requirement Clarity

- [ ] CHK005 Does each capability gate state the behavior when a worker lacks the
  required descriptor or Iceberg semantic capability?
- [ ] CHK006 Are snapshot ID, schema identity, TiKV read timestamp, and CDC
  watermark distinguished without implying one shared transaction clock?
- [ ] CHK007 Are split ownership, completion, retry, deduplication, and fallback
  boundaries precise enough to prevent duplicate or missing rows?
- [ ] CHK008 Are "eligible workers", "large query", and "bounded result stream"
  tied to measurable thresholds or documented configuration?

## Acceptance Criteria Quality

- [ ] CHK009 Can every success criterion be verified from deterministic test or
  execution evidence rather than an unsupported performance claim?
- [ ] CHK010 Does the performance criterion identify data shape, cold/warm state,
  worker count, statistics state, and resource limits?
- [ ] CHK011 Do acceptance scenarios cover both the primary TiFlash route and the
  existing TiDB reader fallback?
- [ ] CHK012 Do diagnostics expose enough route, snapshot, retry, split, and
  consistency evidence to investigate a failed acceptance scenario?

## Scenario and Edge-Case Coverage

- [ ] CHK013 Are delete files, schema evolution, nulls, transformed partitions,
  malformed metadata, changed objects, and missing statistics covered?
- [ ] CHK014 Are coordinator, Exchange, worker, object-store, cancellation, and
  partial-output failures covered independently?
- [ ] CHK015 Are tiny tables, tiny files, skewed files, fewer files than workers,
  and draining workers covered by requirements?
- [ ] CHK016 Are native TiKV, native TiFlash, privileges, roles, transactions,
  prepared statements, aliases, and ROLLUP explicitly protected?

## Security and Governance

- [ ] CHK017 Does the descriptor contract prohibit credentials, tokens, and secret
  file contents while defining secure profile references?
- [ ] CHK018 Does the specification require authorization before remote reads and
  redaction in logs, EXPLAIN, status, and error output?
- [ ] CHK019 Does the plan identify both TiDB and TiFlash owners for shared
  protocol changes and a compatibility release sequence?
- [ ] CHK020 Does the rollout plan define when the TiDB fallback can be narrowed or
  removed and what evidence is required first?

## Notes

- These items intentionally remain unchecked for review by the architecture and
  component owners. They evaluate requirement quality, not implementation status.

## Multi-Format Decoupling

- [ ] CHK021 Does the shared descriptor identify a format kind without embedding a
  provider SDK type or provider-specific planner branch?
- [ ] CHK022 Does each format adapter own version, metadata, partition, delete, and
  schema translation while the host owns SQL semantics and lifecycle?
- [ ] CHK023 Can a second-format conformance adapter reuse generic planner, MPP
  task, cancellation, retry, resource, and result-streaming interfaces unchanged?
- [ ] CHK024 Are format capability negotiation and provider-specific fallback
  separated from shared protocol capability negotiation?

## Cross-Repository Readiness

- [ ] CHK025 Are TiDB, shared protocol, TiFlash, TiKV, and PD ownership boundaries
  explicit for each implementation phase?
- [ ] CHK026 Is the protocol producer/consumer landing order compatible with mixed
  versions and safe rollback?
- [ ] CHK027 Are TiKV and PD explicitly unchanged in V0/V1 unless a tested
  capability or topology dependency requires a reviewed amendment?
- [ ] CHK028 Does every repository have a named CI gate, exact SHA evidence, and a
  rollback action before external scan enablement?

## Native Component Isolation

- [ ] CHK029 Is external-table code isolated behind explicit adapters, modules, or
  protocol contracts in every repository?
- [ ] CHK030 Can native TiDB, TiFlash, TiKV, and PD paths run without loading
  provider SDKs or external scan readers?
- [ ] CHK031 Do import, linkage, initialization, feature-gate, and dispatch checks
  prove that external code is absent from native paths when disabled?
- [ ] CHK032 Are native baseline suites release gates for every external-scan phase?
