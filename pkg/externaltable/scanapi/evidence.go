// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");

package scanapi

import "time"

// ExecutionEvidence is safe to attach to EXPLAIN and runtime diagnostics. It
// contains references and counters only. Storage credentials and opaque tokens
// never enter this structure.
type ExecutionEvidence struct {
	Route                 string
	QueryID               string
	FragmentID            string
	ProtocolVersion       uint32
	SnapshotID            string
	SchemaID              string
	ConsistencyMode       string
	TiKVReadTS            uint64
	WorkerIDs             []string
	AssignedSplits        uint64
	CompletedSplits       uint64
	RetriedSplits         uint64
	BytesRead             uint64
	ObjectStoreRequests   uint64
	RuntimeFilterStatus   string
	FallbackReason        string
	CancellationRequested bool
	CancellationAcked     bool
	StartedAt             time.Time
	FinishedAt            time.Time
}

// Redacted returns a copy suitable for SQL diagnostics. Slice fields are
// copied so callers cannot mutate the original evidence through the result.
func (e ExecutionEvidence) Redacted() ExecutionEvidence {
	e.WorkerIDs = append([]string(nil), e.WorkerIDs...)
	return e
}

// MarkCancellation records the two-phase cancellation contract. A task is
// considered fully cancelled only after every remote descendant acknowledges.
func (e *ExecutionEvidence) MarkCancellation(acknowledged bool) {
	e.CancellationRequested = true
	e.CancellationAcked = acknowledged
}

// Complete records the terminal timestamp without changing the route or
// consistency identity established at planning time.
func (e *ExecutionEvidence) Complete(now time.Time) {
	e.FinishedAt = now
}
