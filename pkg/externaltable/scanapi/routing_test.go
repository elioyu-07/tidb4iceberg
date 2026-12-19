// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");

package scanapi

import "testing"

func TestChooseRouteKeepsLargeMixedInputsInMPP(t *testing.T) {
	consistency := ConsistencyContext{Mode: ConsistencySnapshotAtStart, IcebergSnapshots: map[string]string{"lake": "s1"}, TiKVReadTS: 100}
	chosen, ok := ChooseRoute([]CostAlternative{
		{Route: RouteTiDBFallback, EstimatedCPU: 1, EstimatedNetwork: 1, Eligible: true, LargeInput: true, InputBytesToTiDB: 1 << 30},
		{Route: RouteMixedMPP, EstimatedCPU: 5, EstimatedNetwork: 5, Eligible: true, LargeInput: true, SupportsJoinAgg: true, Consistency: consistency},
	}, true)
	if !ok || chosen.Route != RouteMixedMPP {
		t.Fatalf("chosen route = %#v, ok=%v", chosen, ok)
	}
}

func TestChooseRouteRejectsMixedRouteWithoutIndependentReadPoints(t *testing.T) {
	chosen, ok := ChooseRoute([]CostAlternative{{
		Route: RouteMixedMPP, Eligible: true, Consistency: ConsistencyContext{Mode: ConsistencySnapshotAtStart, IcebergSnapshots: map[string]string{"lake": "s1"}},
	}}, true)
	if ok || chosen.Route != "" {
		t.Fatalf("route without TiKV read point was selected: %#v", chosen)
	}
}

func TestChooseRouteUsesDeterministicTieBreak(t *testing.T) {
	base := ConsistencyContext{Mode: ConsistencySnapshotAtStart, IcebergSnapshots: map[string]string{"lake": "s1"}}
	chosen, ok := ChooseRoute([]CostAlternative{
		{Route: RouteExternalMPP, EstimatedCPU: 2, Eligible: true, Consistency: base},
		{Route: RouteNativeTiFlash, EstimatedCPU: 2, Eligible: true, Consistency: base},
	}, false)
	if !ok || chosen.Route != RouteExternalMPP {
		t.Fatalf("unexpected deterministic tie break: %#v", chosen)
	}
}

func TestChooseRouteForShapeRequiresMixedJoinAggregateSupport(t *testing.T) {
	base := ConsistencyContext{Mode: ConsistencySnapshotAtStart, IcebergSnapshots: map[string]string{"lake": "s1"}, TiKVReadTS: 100}
	chosen, ok := ChooseRouteForShape([]CostAlternative{
		{Route: RouteMixedMPP, EstimatedCPU: 1, Eligible: true, SupportsJoinAgg: false, Consistency: base},
		{Route: RouteNativeTiFlash, EstimatedCPU: 5, Eligible: true, Consistency: base},
	}, true, true)
	if !ok || chosen.Route != RouteNativeTiFlash {
		t.Fatalf("unsupported mixed shape was selected: %#v", chosen)
	}
}
