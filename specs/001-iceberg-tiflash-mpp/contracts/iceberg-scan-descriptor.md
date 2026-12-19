# Contract: Iceberg Scan Descriptor (Format Adapter)

## Purpose

Defines the Iceberg specialization of the format-neutral contract in
`external-scan-descriptor.md`. The generated transport representation may be
protobuf or another shared protocol, but field meaning and compatibility rules
are stable. Generic planner and task lifecycle code must not depend on these
Iceberg-specific fields.

## Dispatch envelope

```text
IcebergScanDispatch {
  protocol_version
  query_id
  fragment_id
  binding: IcebergSnapshotBinding
  projected_columns[]
  predicate
  splits[]
  delete_files[]
  storage_profile_ref
  runtime_filter_policy
  resource_limits
}
```

The envelope MUST NOT contain access keys, bearer tokens, secret-file contents,
or raw TiDB/Go/C++ implementation pointers. `storage_profile_ref` identifies a
worker-visible secure profile or delegated capability.

## Compatibility negotiation

1. TiDB asks eligible workers for `WorkerCapability` before dispatch.
2. TiDB selects a protocol version supported by every worker assigned to the
   fragment.
3. A worker that cannot consume the selected version rejects the task before
   reading data.
4. TiDB may select the TiDB reader fallback when no compatible worker set exists.
5. A descriptor version is immutable after dispatch. New optional fields require
   a versioned capability or a documented default.

## Split ownership and retry

- `split_id` is unique within a descriptor.
- A worker attempt reports `started`, `completed`, or a terminal error.
- Only one completion for a split is accepted by the coordinator.
- A retry keeps the same snapshot and split identity but receives a new attempt
  identity.
- A failed attempt's uncommitted output is discarded before retry or fallback.

## Result and status behavior

Workers stream typed columnar batches with the descriptor's projected-column
order. The result stream carries query-level status separately from data batches.
Cancellation is propagated to scan, decode, delete application, Exchange, and
result writers. The coordinator reports route, retries, fallback reason, and
snapshot evidence without credentials.

## Semantic requirements

The connector MUST preserve supported Iceberg partition transforms, schema
mapping, null behavior, timezone behavior, Parquet decoding, and declared delete
semantics. Runtime filters and file metrics are pruning hints only. If a worker
cannot prove that pruning is safe, it must read the candidate rows and let SQL
semantics decide the result.
