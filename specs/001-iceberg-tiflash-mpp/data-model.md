# Data Model: Iceberg Queries on TiFlash MPP

## IcebergSnapshotBinding

Immutable read identity for one table reference in one query.

| Field | Type | Required | Constraints |
|---|---|---:|---|
| `catalog_name` | canonical identifier | yes | Must identify the authorized catalog binding |
| `namespace` | canonical identifier list | yes | Must match the catalog namespace |
| `table_name` | canonical identifier | yes | Must match the resolved table |
| `table_uuid` | UUID string | yes | Must match the metadata response |
| `snapshot_id` | positive 64-bit integer | yes | Must exist in the selected table metadata |
| `schema_id` | positive integer | yes | Must be the schema used to plan projection and types |
| `consistency_mode` | enum | yes | `snapshot_at_start`, `cdc_watermark`, or `materialized_strong` |
| `tikv_read_ts` | unsigned integer | conditional | Required for a mixed TiKV/Iceberg query |
| `cdc_watermark` | opaque token | conditional | Required only for `cdc_watermark` mode |

## IcebergScanDescriptor

Versioned work contract sent from the TiDB coordinator to TiFlash workers.

| Field | Type | Required | Constraints |
|---|---|---:|---|
| `protocol_version` | unsigned integer | yes | Worker must advertise compatibility before dispatch |
| `query_id` | opaque identifier | yes | Stable for one coordinator query |
| `fragment_id` | opaque identifier | yes | Identifies one MPP scan fragment |
| `binding` | IcebergSnapshotBinding | yes | All splits must use the same binding |
| `projected_columns` | ordered column descriptors | yes | Order must match result schema |
| `predicate` | typed expression tree | yes | Only SQL-safe pushdown expressions are allowed |
| `splits` | ordered split list | yes | Each split has unique ownership within a fragment |
| `delete_files` | delete references | yes | May be empty only when the snapshot has no deletes |
| `storage_profile_ref` | opaque reference | yes | Must not contain credentials or tokens |
| `runtime_filter_policy` | policy enum | yes | Pruning may reduce work but never remove unproven rows |
| `resource_limits` | bounded limits | yes | Includes bytes, requests, memory, and task deadline |

## IcebergScanSplit

Replayable unit of file or row-group work.

| Field | Type | Required | Constraints |
|---|---|---:|---|
| `split_id` | opaque identifier | yes | Unique within a descriptor |
| `file_uri` | canonical object URI | yes | Must belong to the bound table snapshot |
| `file_format` | enum | yes | V1 supports Parquet only |
| `byte_range` | optional range | no | Must be within the object when present |
| `row_group_ids` | ordered integer list | no | Must identify existing row groups when present |
| `file_size_bytes` | unsigned integer | yes | Used for scheduling and accounting |
| `file_record_count` | unsigned integer | yes | Used for estimates and validation |
| `partition_values` | typed map | yes | Encoded with Iceberg partition transforms |
| `owner_attempt` | task attempt identity | yes | Changes on replay and is idempotent |

## WorkerCapability

Capabilities advertised by a TiFlash worker before dispatch.

| Field | Type | Required | Constraints |
|---|---|---:|---|
| `worker_id` | opaque identifier | yes | Unique for the worker lifetime |
| `descriptor_versions` | version set | yes | Must include the selected protocol version |
| `supported_formats` | enum set | yes | V1 must include Parquet |
| `delete_modes` | enum set | yes | Advertises position/equality delete support |
| `schema_evolution` | boolean | yes | Must be true for evolved-schema snapshots |
| `max_concurrent_splits` | positive integer | yes | Bounded by resource governance |
| `object_store_profiles` | opaque reference set | yes | No secret values are returned |
| `health_state` | enum | yes | `eligible`, `draining`, or `unavailable` |

## MPPQueryTask

Coordinator lifecycle for one remote execution.

States: `planned → dispatched → running → succeeded`, with failure transitions to
`retrying`, `fallback`, `cancelled`, or `failed`.

Required invariants:

- A task attempt never changes its Iceberg snapshot binding.
- A completed split is committed once, and replayed attempts cannot duplicate it.
- Cancellation is terminal for all descendants.
- Fallback starts from a known uncommitted boundary or replays the complete query.

## ExecutionEvidence

Observable evidence attached to EXPLAIN or runtime diagnostics.

Required fields include route, snapshot ID, protocol version, worker IDs,
assigned/completed/retried split counts, fallback reason, bytes read, object-store
requests, runtime-filter status, cancellation status, and consistency context.

## Format-neutral external scan overlay

The following entities are the shared contract. Iceberg-specific metadata remains
inside the adapter payload and must not become a generic planner field.

### ExternalTableFormat

| Field | Type | Required | Constraints |
|---|---|---:|---|
| `format_kind` | registered identifier | yes | Examples include `iceberg`; unknown kinds are rejected before dispatch |
| `adapter_version` | version | yes | Identifies the provider translation behavior |
| `capability_namespace` | identifier | yes | Prevents capabilities from one format being interpreted as another |

### ExternalSnapshotBinding

| Field | Type | Required | Constraints |
|---|---|---:|---|
| `format` | ExternalTableFormat | yes | The adapter that owns version semantics |
| `table_identity` | canonical opaque identity | yes | Stable for the bound table reference |
| `version_identity` | canonical opaque identity | yes | Format-neutral version field, such as an Iceberg snapshot ID |
| `schema_identity` | canonical opaque identity | yes | Stable schema selected for the descriptor |
| `format_payload` | opaque typed payload | yes | Interpreted only by the matching format adapter |
| `consistency_mode` | shared enum | yes | Uses the same mixed-query modes as IcebergSnapshotBinding |

### ExternalScanDescriptor

| Field | Type | Required | Constraints |
|---|---|---:|---|
| `format` | ExternalTableFormat | yes | Must match `binding.format` and worker capability |
| `binding` | ExternalSnapshotBinding | yes | Immutable across all splits and retries |
| `projection` | shared column descriptors | yes | Ordered result schema independent of provider SDK |
| `predicate` | shared expression tree | yes | Provider adapter may translate only proven-safe predicates |
| `splits` | shared split envelope list | yes | Provider payload may carry format-specific file references |
| `capabilities` | shared requirement set | yes | Negotiated before dispatch |
| `resource_limits` | shared bounded limits | yes | Applies regardless of table format |
| `failure_policy` | shared retry/cancel policy | yes | Applies regardless of table format |

### FormatAdapterCapability

| Field | Type | Required | Constraints |
|---|---|---:|---|
| `format_kind` | registered identifier | yes | Must match the adapter and descriptor |
| `format_version` | version | yes | Identifies metadata and semantic support |
| `supported_semantics` | enum set | yes | Includes scan, deletes, schema evolution, and partition behavior |
| `translation_features` | enum set | yes | Describes adapter-owned metadata and predicate translation |
| `fallback_kind` | registered identifier | conditional | Provider-specific fallback when shared execution is unavailable |

The generic planner and MPP task manager depend only on these overlay entities.
`IcebergSnapshotBinding`, `IcebergScanDescriptor`, and Iceberg delete references
are format-specific specializations selected by `format_kind`.
