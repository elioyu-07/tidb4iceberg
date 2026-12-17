// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package scanapi is the TiDB-facing contract for statement-bound scans.
package scanapi

import (
	"context"
	"time"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/externaltable"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/types"
)

// BoundTable exposes the schema of an already selected read version. It must
// not resolve "current" again while constructing a planner or opening a scan.
type BoundTable interface {
	TableInfo() (*model.TableInfo, error)
	NewScanPlanner(ctx context.Context, joinInput bool) Planner
}

// FilterOptions carry host evaluation settings without a planner context.
type FilterOptions struct {
	Location                         *time.Location
	Prepared, DisableIntegerPushdown bool
}

// Planner is private to one relation in one optimization. It may derive a
// conservative storage filter, but TiDB still evaluates all SQL predicates.
type Planner interface {
	PlanFilters(FilterOptions, *expression.Schema, []*types.FieldName, []expression.Expression)
	HasFilter() bool
	ExplainScan(ExplainInput) string
}

// ExplainInput contains already-selected plan evidence, not a physical plan.
type ExplainInput struct {
	Columns    []*model.ColumnInfo
	Estimate   *externaltable.ScanEstimate
	JoinFilter *externaltable.JoinFilter
}
