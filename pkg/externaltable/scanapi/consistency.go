// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");

package scanapi

import (
	"errors"
	"fmt"
)

const (
	ConsistencySnapshotAtStart    = "snapshot_at_start"
	ConsistencyCDCWatermark       = "cdc_watermark"
	ConsistencyMaterializedStrong = "materialized_strong"
)

var (
	ErrInvalidConsistency = errors.New("invalid external consistency context")
	ErrMissingReadPoint   = errors.New("external consistency context has a missing read point")
)

// ConsistencyContext keeps TiKV and external read points explicit. They are
// independent clocks and are never compared numerically.
type ConsistencyContext struct {
	Mode             string
	IcebergSnapshots map[string]string
	TiKVReadTS       uint64
	CDCWatermark     []byte
}

// Validate checks only shared consistency invariants. Provider-specific
// snapshot interpretation remains inside the format adapter.
func (c ConsistencyContext) Validate(mixedInput bool) error {
	switch c.Mode {
	case ConsistencySnapshotAtStart:
		if len(c.IcebergSnapshots) == 0 {
			return fmt.Errorf("%w: iceberg snapshot", ErrMissingReadPoint)
		}
	case ConsistencyCDCWatermark:
		if len(c.IcebergSnapshots) == 0 || len(c.CDCWatermark) == 0 {
			return fmt.Errorf("%w: cdc watermark and snapshot", ErrMissingReadPoint)
		}
	case ConsistencyMaterializedStrong:
		if len(c.IcebergSnapshots) == 0 {
			return fmt.Errorf("%w: materialized snapshot", ErrMissingReadPoint)
		}
	default:
		return fmt.Errorf("%w: %q", ErrInvalidConsistency, c.Mode)
	}
	if mixedInput && c.TiKVReadTS == 0 {
		return fmt.Errorf("%w: TiKV read timestamp", ErrMissingReadPoint)
	}
	if !mixedInput && c.TiKVReadTS != 0 {
		return fmt.Errorf("%w: TiKV timestamp without native input", ErrInvalidConsistency)
	}
	return nil
}

// Explain returns stable, redacted diagnostics. Snapshot IDs and TiKV read TS
// remain separate fields for operators and are never merged into one value.
func (c ConsistencyContext) Explain() map[string]any {
	snapshots := make(map[string]string, len(c.IcebergSnapshots))
	for table, snapshot := range c.IcebergSnapshots {
		snapshots[table] = snapshot
	}
	return map[string]any{
		"consistency_mode":      c.Mode,
		"tikv_read_ts":          c.TiKVReadTS,
		"iceberg_snapshots":     snapshots,
		"cdc_watermark_present": len(c.CDCWatermark) != 0,
	}
}
