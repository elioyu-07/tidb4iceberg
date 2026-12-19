# Phase 0 Research: Iceberg Queries on TiFlash MPP

## Decision 1: Keep TiDB as the control plane and move physical Iceberg execution to TiFlash

- **Decision**: TiDB continues to parse SQL, authorize access, bind the snapshot,
  optimize the query, negotiate capabilities, create the task, and return the
  final result. TiFlash executes the Iceberg scan and the MPP operators through a
  native C++ Parquet/Arrow reader that reuses its object-storage and columnar
  execution infrastructure.
- **Rationale**: The existing TiDB path already owns SQL semantics, privileges,
  snapshot binding, and plan-cache freshness. TiFlash already has MPP task,
  Exchange, runtime-filter, columnar execution, and remote object-storage
  infrastructure. Keeping those responsibilities in their existing owners avoids
  routing large lake data through TiDB or turning TiKV into a lake worker.
- **Alternatives considered**:
  - Keep all reads in TiDB: lowest migration cost, but one TiDB process remains
    the large-file scan bottleneck and cannot use TiFlash MPP for Iceberg data.
  - Materialize all Iceberg data into TiKV: provides one transactional read path,
    but duplicates storage, adds write amplification and synchronization delay,
    and makes OLTP resources carry cold lake data.
  - Make TiFlash call the TiDB reader over RPC: reuses Go code, but streams the
    full data through TiDB and prevents TiFlash from owning the scan pipeline.

## Decision 2: Extend the existing TiDB external-scan boundary with a versioned format-neutral descriptor

- **Decision**: Reuse `pkg/externaltable/scanapi` as the TiDB-facing planning
  boundary. Add an Iceberg descriptor model and a serialization contract rather
  than copying the `icebergcatalog` reader into TiFlash.
- **Rationale**: `BoundTable`, `Planner`, `BatchPlan`, `Reader`, estimates, runtime
  pruning, and metadata aggregate interfaces already isolate provider behavior.
  A descriptor can be generated after the existing planner has fixed the snapshot
  and predicates, then consumed by a TiFlash connector or a fallback reader.
- **Alternatives considered**:
  - Put TiFlash-specific types in generic planner nodes: rejected because it
    increases coupling and makes native-table behavior harder to guard.
  - Serialize the current Go `ScanSource`: rejected because implementation state,
    credentials, and SDK types are not a stable cross-process contract.

## Decision 3: Use the shared TiDB/TiFlash protobuf surface for format-neutral dispatch

- **Decision**: Define versioned external scan, format adapter, and capability messages
  in the shared protocol used by TiDB and TiFlash. Keep the contract independent
  of C++ and Go object layouts and use opaque storage-profile references instead
  of credentials.
- **Rationale**: TiFlash already consumes TiDB DAG/protobuf plans and has MPP task
  dispatch, Exchange, runtime filters, cancellation, and status reporting. A
  shared schema provides compatibility negotiation and makes protocol evolution
  reviewable in both repositories.
- **Alternatives considered**:
  - A private JSON RPC: easier to prototype, but introduces a second dispatch
    channel and duplicates cancellation, authentication, and task lifecycle.
  - Embedding a Go service beside TiDB: useful as a temporary experiment, but it
    keeps the primary data path outside TiFlash and adds another operational tier.

## Decision 4: Fixed snapshot plus replayable split ownership

- **Decision**: The coordinator binds one snapshot and schema identity, creates
  disjoint replayable file or row-group splits, and sends them with an idempotent
  task identity. Workers acknowledge split completion and can be re-assigned.
- **Rationale**: Iceberg snapshots provide immutable read inputs, while the generic contract carries an opaque format-owned version identity. Explicit split
  ownership makes retry and deduplication testable and prevents combining partial
  output from different snapshots.
- **Alternatives considered**:
  - Let workers independently resolve the current snapshot: rejected because
    concurrent commits can produce mixed results.
  - Stream untracked file batches: rejected because a coordinator cannot safely
    retry or prove exactly-once row ownership.

## Decision 5: Use a native TiFlash Parquet/Arrow reader for the production path

- **Decision**: V1 uses a TiFlash-native C++ Parquet/Arrow reader for fixed-snapshot
  Scan + Filter + Project. It reuses TiFlash S3RandomAccessFile, read limiting,
  cache, and columnar blocks. The TiDB Go reader remains the semantic oracle and
  fallback. An external scan service is not the production data path.
- **Rationale**: A service would add network serialization, deployment, backpressure,
  authentication, HA, and a second task scheduler while preventing TiFlash from
  owning file scanning. Native reading keeps split ownership and MPP resource
  control in one execution framework.
- **Alternatives considered**:
  - Independent scan service: reserved for migration validation or fallback, not
    the primary architecture.
  - Reuse TiFlash native-table reader: rejected because it does not understand
    Parquet/Iceberg metadata and snapshot semantics.

## Decision 6: Capability-gated rollout with TiDB fallback

- **Decision**: Start with Iceberg-only read-only Scan + Filter + Project. TiDB
  selects TiFlash only when all required capabilities are advertised. Unsupported
  plans use the existing TiDB reader and record the fallback reason.
- **Rationale**: This gives a semantic baseline while the TiFlash connector grows.
  Capability negotiation prevents a new descriptor from reaching an older worker.
- **Alternatives considered**:
  - Enable TiFlash for all queries immediately: rejected because delete files,
    schema evolution, and mixed-query semantics need staged validation.
  - Remove the TiDB reader immediately: rejected because it removes the only
    trusted fallback during migration.

## Decision 7: Mixed-query consistency is explicit, not implicitly strong

- **Decision**: Record TiKV read timestamp and Iceberg snapshot ID independently.
  A mixed query declares snapshot-at-start, CDC-watermark, or materialized-strong
  consistency. Without a valid cross-engine contract, diagnostics state that the
  read points are separate.
- **Rationale**: TiKV MVCC and Iceberg commits are different timelines. Naming the
  consistency mode prevents users and operators from inferring guarantees that
  the system does not provide.
- **Alternatives considered**:
  - Treat query start time as a global timestamp: rejected because it does not
    atomically order TiKV and Iceberg commits.
  - Claim strong consistency from matching wall-clock times: rejected because
    clock agreement does not establish commit visibility.

## Existing code and external integration evidence

- TiDB `pkg/externaltable/scanapi/scan.go` already defines `BoundTable`, planner,
  batch plan, reader, estimates, runtime pruning, and metadata aggregate hooks.
- TiDB `pkg/icebergcatalog/scan.go`, `predicate.go`, `estimate.go`, and
  `inspect.go` already bind snapshots, inspect files, derive filters, and produce
  scan evidence. They remain the semantic baseline and fallback.
- TiDB planner paths use `PhysicalMemTable.ExternalRead` and `ExternalScanPlanner`
  to dispatch external reads. The new path must add an explicit capability gate
  instead of changing native physical table routing.
- TiFlash exposes MPP task lifecycle in `dbms/src/Flash/Mpp/MPPTask.*` and
  `MPPTaskManager.*`, DAG/protobuf plan handling in
  `dbms/src/Flash/Coprocessor/DAGRequest.*`, runtime filters in
  `dbms/src/Flash/Coprocessor/RuntimeFilterMgr.*`, and Exchange operators under
  `dbms/src/Flash/Mpp` and `dbms/src/Flash/Planner/Plans`.
- TiFlash exposes remote object storage primitives under
  `dbms/src/Storages/S3`, including `S3RandomAccessFile`, credentials handling,
  retry, read limiting, and file cache. The connector should reuse these rather
  than create a second storage client.

## Research risks that remain bounded

- The exact shared protobuf package and release sequencing must be agreed with
  TiFlash owners before cross-repository implementation. The contract artifact
  below defines the logical fields and compatibility behavior without assuming a
  particular generated-code package.
- Iceberg delete-file implementation details differ by TiFlash reader stack. V1
  therefore gates delete support explicitly and keeps the TiDB reader fallback
  for unsupported files.

## Decision 8: Use adapter isolation for future table formats

- **Decision**: Keep format-neutral entities in the shared external scan contract.
  Each provider implements a catalog/version adapter that translates its own
  metadata, partition, delete, and schema semantics into that contract.
- **Rationale**: Future Hudi, Delta, or another format can reuse planner, MPP task,
  cancellation, retry, resource, and result-streaming code without introducing
  provider branches throughout TiDB or TiFlash. Iceberg remains the first adapter
  and semantic baseline.
- **Alternatives considered**:
  - Add one new planner and worker branch per format: rejected because coupling and
    regression surface grow with every provider.
  - Force all formats into Iceberg vocabulary: rejected because version and delete
    semantics differ and would create misleading guarantees.

## Decision 9: Use explicit cross-repository ownership and minimize first-release changes

- **Decision**: TiDB owns SQL planning, authorization, descriptor generation, and
  fallback. The shared tipb/kvproto repository owns wire compatibility. TiFlash
  owns the external scan connector, split execution, MPP operators, and worker
  capability handshake. TiKV and PD remain unchanged for first-release Iceberg
  scanning unless a tested topology or resource requirement proves a change is
  necessary.
- **Rationale**: Current TiDB code already discovers TiFlash stores through its
  topology/region cache and probes MPP health. TiFlash already owns MPP task,
  Exchange, cancellation, and object-storage infrastructure. Putting Iceberg
  file-scan semantics into TiKV or adding PD-specific metadata before a concrete
  dependency would enlarge the release surface and create rollback coupling.
- **Alternatives considered**:
  - Put external split scheduling in PD: rejected for V1 because PD is the cluster
    topology authority, not the query-data scheduler. A later resource-placement
    requirement can add a separate PD contract.
  - Make TiKV read Iceberg files: rejected because it violates the hot/transactional
    storage boundary and duplicates the lake data plane.
  - Let each repository evolve the protocol independently: rejected because mixed
    versions would make descriptor compatibility and rollback unverifiable.

## Cross-repository evidence

- TiDB uses `pkg/store/copr` MPP clients, TiFlash store discovery, MPP health
  probing, and existing TiFlash labels. These are the starting points for endpoint
  selection and worker health, not a new PD data path.
- TiFlash has MPP task lifecycle under `dbms/src/Flash/Mpp`, DAG/protocol parsing
  under `dbms/src/Flash/Coprocessor`, and remote object-storage primitives under
  `dbms/src/Storages/S3`.
- TiKV remains the native storage engine for TiDB transactions and hot data. No
  Iceberg scan worker or full-lake replica is required in V0/V1.
- PD remains the topology and placement authority. V0/V1 use existing store
  discovery and TiFlash worker handshake. A PD change is a separately gated phase
  only if capability/resource placement cannot be represented safely otherwise.
