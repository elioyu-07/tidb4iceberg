# Contract: Consistency and Failure Semantics

## Consistency context

Every query carries:

- `tikv_read_ts` when a TiKV input is present
- `iceberg_snapshot_id` for each Iceberg table binding
- `cdc_watermark` when a CDC-based cross-engine guarantee is available
- `consistency_mode` describing the guarantee actually provided

TiKV timestamps and Iceberg snapshot IDs are never compared as if they were one
clock. Diagnostics expose them separately.

## Supported modes

- `snapshot_at_start`: each engine reads a point selected at query start, with no
  claim of atomic cross-engine visibility.
- `cdc_watermark`: the coordinator proves that the selected TiKV timestamp and
  Iceberg snapshot are covered by a declared CDC watermark.
- `materialized_strong`: the query reads a selected dataset materialized into one
  transactionally governed engine.

Unsupported or absent modes MUST be reported as separate read points, not hidden.

## Failure policy

- A task may retry a failed split only with the same snapshot and descriptor.
- A coordinator may reassign an uncommitted split to another eligible worker.
- A worker failure after partial output requires discard and replay from a known
  boundary. Partial output cannot be combined with a full fallback execution.
- If the coordinator cannot prove disjoint ownership, it MUST replay the complete
  query or return an error rather than risk duplicate rows.
- Cancellation is propagated to every descendant task and is acknowledged in
  execution evidence.
- Fallback to the TiDB reader is selected before remote reads when capability
  negotiation fails. Mid-query fallback requires a replay-safe boundary.
