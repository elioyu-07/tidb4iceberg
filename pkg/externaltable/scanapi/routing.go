// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");

package scanapi

import "sort"

// RouteKind identifies an execution alternative without binding the planner to
// a particular storage implementation.
type RouteKind string

const (
	RouteTiKV          RouteKind = "tikv"
	RouteNativeTiFlash RouteKind = "native_tiflash"
	RouteExternalMPP   RouteKind = "external_mpp"
	RouteMixedMPP      RouteKind = "mixed_mpp"
	RouteTiDBFallback  RouteKind = "tidb_external_fallback"
)

// CostAlternative is a conservative score supplied by the planner. Input
// bytes are kept separate so callers can enforce the rule that two large sides
// must not be pulled into TiDB solely because the score ties.
type CostAlternative struct {
	Route            RouteKind
	EstimatedCPU     float64
	EstimatedNetwork float64
	EstimatedMemory  float64
	InputBytesToTiDB float64
	Eligible         bool
	LargeInput       bool
	SupportsJoinAgg  bool
	Consistency      ConsistencyContext
}

func (c CostAlternative) score() float64 {
	return c.EstimatedCPU + c.EstimatedNetwork + c.EstimatedMemory
}

// ChooseRoute applies the mixed-query safety rule before comparing costs. A
// candidate that moves both large inputs to TiDB is ineligible even when its
// arithmetic score is lower.
func ChooseRoute(candidates []CostAlternative, mixed bool) (CostAlternative, bool) {
	return ChooseRouteForShape(candidates, mixed, false)
}

// ChooseRouteForShape adds the physical-shape requirement used by mixed JOIN
// and aggregation planning. An MPP candidate that cannot execute the required
// shape is rejected even if its scan-only score is lower.
func ChooseRouteForShape(candidates []CostAlternative, mixed, requiresJoinAgg bool) (CostAlternative, bool) {
	eligible := make([]CostAlternative, 0, len(candidates))
	for _, candidate := range candidates {
		if !candidate.Eligible {
			continue
		}
		if requiresJoinAgg && candidate.Route == RouteMixedMPP && !candidate.SupportsJoinAgg {
			continue
		}
		if mixed && candidate.LargeInput && candidate.InputBytesToTiDB > 0 && candidate.Route == RouteTiDBFallback {
			continue
		}
		if err := candidate.Consistency.Validate(mixed); err != nil {
			continue
		}
		eligible = append(eligible, candidate)
	}
	if len(eligible) == 0 {
		return CostAlternative{}, false
	}
	sort.SliceStable(eligible, func(i, j int) bool {
		if eligible[i].score() != eligible[j].score() {
			return eligible[i].score() < eligible[j].score()
		}
		if eligible[i].InputBytesToTiDB != eligible[j].InputBytesToTiDB {
			return eligible[i].InputBytesToTiDB < eligible[j].InputBytesToTiDB
		}
		return eligible[i].Route < eligible[j].Route
	})
	return eligible[0], true
}
