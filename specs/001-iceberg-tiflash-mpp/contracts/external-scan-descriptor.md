# Contract: Format-Neutral External Scan Descriptor

## Purpose

Defines the stable control-plane/data-plane contract for external table formats.
Iceberg is the first adapter, but the generic planner and TiFlash MPP lifecycle
must not depend on Iceberg SDK types or metadata field names.

## Envelope

```text
ExternalScanDispatch {
  protocol_version
  format: ExternalTableFormat
  binding: ExternalSnapshotBinding
  projection[]
  predicate
  splits[]
  capabilities
  resource_limits
  failure_policy
}
```

`binding.format_payload` and format-specific split payloads are typed opaque
values. Only the adapter registered for `format.format_kind` may decode them.
The envelope MUST NOT contain credentials, bearer tokens, secret-file contents,
or provider object pointers.

## Responsibilities

- The **TiDB host** owns SQL semantics, authorization, query lifecycle, generic
  projection/predicate representation, worker selection, capability negotiation,
  cancellation, retry boundaries, and result aggregation.
- A **format adapter** owns catalog lookup, version/snapshot semantics, metadata
  and partition translation, format-specific delete/schema behavior, and safe
  predicate translation.
- A **TiFlash connector** owns the physical reader and MPP execution for a format
  after it validates the shared envelope and selects the matching adapter.
- A **fallback adapter** may execute the same format through an existing reader,
  but the fallback is selected by capability and never receives another format's
  payload.

## Registration and capability negotiation

1. A format adapter registers a stable `format_kind`, adapter version, and
   capability namespace.
2. The coordinator resolves a table through the selected adapter and creates an
   `ExternalSnapshotBinding`.
3. Workers advertise protocol versions and `FormatAdapterCapability` values.
4. The coordinator selects only workers that support both the shared protocol and
   the requested format semantics.
5. If no compatible set exists, the coordinator selects the provider-specific
   fallback or returns a clear unsupported-capability error before remote reads.

Adding a second format must add an adapter and conformance tests. It must not add
format branches to generic planner, executor, task, cancellation, retry, or result
streaming code.

## Evolution rules

- New optional envelope fields require a version or a documented default.
- Format payload changes require an adapter-version change and compatibility tests.
- A worker must reject an unknown format kind or incompatible adapter version
  before opening object storage.
- Shared resource limits, cancellation, retry, and evidence fields retain the same
  meaning for every format.
