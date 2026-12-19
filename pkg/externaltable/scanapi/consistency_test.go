// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");

package scanapi

import (
	"errors"
	"testing"
)

func TestConsistencyContextKeepsIndependentReadPoints(t *testing.T) {
	c := ConsistencyContext{
		Mode:             ConsistencyCDCWatermark,
		IcebergSnapshots: map[string]string{"lake.orders": "snapshot-7"},
		TiKVReadTS:       123,
		CDCWatermark:     []byte("opaque-watermark"),
	}
	if err := c.Validate(true); err != nil {
		t.Fatal(err)
	}
	explained := c.Explain()
	if explained["tikv_read_ts"] != uint64(123) {
		t.Fatalf("unexpected TiKV read point: %#v", explained["tikv_read_ts"])
	}
	if explained["iceberg_snapshots"].(map[string]string)["lake.orders"] != "snapshot-7" {
		t.Fatalf("snapshot identity was not exposed: %#v", explained)
	}
	if explained["cdc_watermark_present"] != true {
		t.Fatalf("watermark presence was not exposed: %#v", explained)
	}
}

func TestConsistencyContextRejectsMissingMixedReadPoint(t *testing.T) {
	c := ConsistencyContext{Mode: ConsistencySnapshotAtStart, IcebergSnapshots: map[string]string{"t": "s"}}
	if !errors.Is(c.Validate(true), ErrMissingReadPoint) {
		t.Fatalf("expected missing TiKV read point, got %v", c.Validate(true))
	}
}

func TestConsistencyContextDoesNotAcceptTiKVClockForExternalOnlyQuery(t *testing.T) {
	c := ConsistencyContext{Mode: ConsistencySnapshotAtStart, IcebergSnapshots: map[string]string{"t": "s"}, TiKVReadTS: 10}
	if !errors.Is(c.Validate(false), ErrInvalidConsistency) {
		t.Fatalf("expected independent clock rejection, got %v", c.Validate(false))
	}
}
