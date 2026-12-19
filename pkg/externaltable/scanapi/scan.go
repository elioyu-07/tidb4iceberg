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
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/execdetails"
)

// BoundTable exposes the schema of an already selected read version. It must
// not resolve "current" again while constructing a planner or opening a scan.
type BoundTable interface {
	TableInfo() (*model.TableInfo, error)
	SourceName() string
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
	BuildScan() BatchPlan
}

// ExplainInput contains already-selected plan evidence, not a physical plan.
type ExplainInput struct {
	Columns    []*model.ColumnInfo
	Estimate   *externaltable.ScanEstimate
	JoinFilter *externaltable.JoinFilter
}

// BatchPlan is a scan against the bound version. NewReader must not perform
// I/O; TiDB builds executors before opening them. Each reader owns its state.
type BatchPlan interface {
	NewReader(ReadOptions) Reader
}

// ReadOptions carry the final ordered projection and statement-local hooks.
// The reader may borrow Columns but may not mutate it.
type ReadOptions struct {
	Columns                                 []*model.ColumnInfo
	BatchSize                               int
	Location                                *time.Location
	TypeContext                             types.Context
	JoinFilter                              *externaltable.JoinFilter
	DisableRuntimePruning, ProfileRowGroups bool
	TrackBytes                              func(int64)
	PublishStats                            func(execdetails.RuntimeStats)
}

// Reader fills the caller-owned Chunk, up to its requested rows. An empty
// Chunk with nil error means EOF; read failures must not be hidden. A zero-
// column projection still returns its row count. Data in the Chunk must
// remain valid after the reader closes. Close must release partial Open
// state and be safe when Open fails. TiDB cancels the Open context on Close.
type Reader interface {
	Open(context.Context) error
	Next(context.Context, *chunk.Chunk) error
	Close() error
}

// MetadataCounter can try an exact count during Open. Its caller must also
// establish eligibility from the final SQL plan. If no count is available,
// Next still returns ordinary rows.
type MetadataCounter interface {
	EnableMetadataCount()
	MetadataRowCount() (int64, bool)
}

// MetadataAggregate describes a scalar aggregate that storage may answer from
// complete file metrics. The executor still owns the SQL aggregate semantics
// and falls back to rows when the provider cannot prove the result.
type MetadataAggregate struct {
	Function string
	FieldID  int64
}

// MetadataAggregator can try an exact scalar aggregate during Open.
type MetadataAggregator interface {
	EnableMetadataAggregate(MetadataAggregate)
	MetadataAggregateValue() (types.Datum, bool)
}

// RuntimePruner consumes a complete, compatible build key set. A fallback
// result must not exclude any rows. This interface is optional.
type RuntimePruner interface {
	EncodeBuildKey(chunk.Row, int) (externaltable.BuildKey, bool)
	ApplyBuildKeys(externaltable.BuildKeyResult)
	BuildKeyProjection() (reset func(), add func(externaltable.BuildKey) bool)
}

// ScanEstimator supplies optional, conservative evidence for scan costing.
type ScanEstimator interface {
	EstimateExternalScan([]*model.ColumnInfo) *externaltable.ScanEstimate
}

// EstimateCoverage tells the optimizer not to charge the same selectivity
// twice. It can never cause a SQL predicate to be removed.
type EstimateCoverage interface {
	SelectionCoveredByEstimate(*externaltable.ScanEstimate, []expression.Expression, expression.EvalContext) bool
}

// MetadataCountPlanner can nominate a count when storage predicates and SQL
// predicates agree exactly. The reader must separately prove the count.
type MetadataCountPlanner interface {
	MetadataCountCandidate(*expression.Schema, []*model.ColumnInfo, []expression.Expression) (string, bool)
}

// MetadataAggregatePlanner can nominate a min/max aggregate whose complete
// file metrics can be checked by the provider during scan open.
type MetadataAggregatePlanner interface {
	MetadataAggregateCandidate(*expression.Schema, []*model.ColumnInfo, []expression.Expression, string, int64) (string, bool)
}

// RuntimeKeyPlanner validates a prospective build-key encoding against SQL
// equality and the bound scan. Without a pruning estimate, TiDB does not wait
// on build keys on behalf of a scan.
type RuntimeKeyPlanner interface {
	RuntimeJoinKeyKind(*expression.ScalarFunction, *types.FieldType, *types.FieldType, *model.ColumnInfo) (externaltable.JoinKeyKind, bool)
}

// ExternalScanCapabilityGate selects a remote worker only when it supports the
// format-neutral descriptor and the requested provider semantics.
type ExternalScanCapabilityGate interface {
	CanExecuteExternalScan(ExternalScanDescriptor) (bool, string)
}
