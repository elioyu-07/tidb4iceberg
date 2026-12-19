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

package core

import (
	"fmt"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/expression/aggregation"
	"github.com/pingcap/tidb/pkg/externaltable"
	"github.com/pingcap/tidb/pkg/externaltable/scanapi"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/planner/property"
	"github.com/pingcap/tidb/pkg/planner/util/costusage"
	"github.com/pingcap/tidb/pkg/planner/util/optimizetrace"
	"github.com/pingcap/tidb/pkg/types"
)

// MetadataCountScan identifies a complete COUNT(*) over one scan and asks the
// scan whether its predicate coverage allows trying a metadata count.
func (p *basePhysicalAgg) MetadataCountScan() (*PhysicalMemTable, string) {
	if len(p.GroupByItems) != 0 || len(p.AggFuncs) != 1 || len(p.Children()) != 1 {
		return nil, ""
	}
	count := p.AggFuncs[0]
	if count.Name != ast.AggFuncCount || count.Mode != aggregation.CompleteMode ||
		count.HasDistinct || len(count.OrderByItems) != 0 || len(count.Args) != 1 {
		return nil, ""
	}
	// The parser represents COUNT(*) using the constant integer 1.
	arg, ok := count.Args[0].(*expression.Constant)
	if !ok || arg.DeferredExpr != nil || arg.ParamMarker != nil ||
		arg.Value.Kind() != types.KindInt64 || arg.Value.GetInt64() != 1 {
		return nil, ""
	}

	child := p.Children()[0]
	var conditions []expression.Expression
	if selection, ok := child.(*PhysicalSelection); ok {
		if len(selection.Children()) != 1 {
			return nil, ""
		}
		conditions = selection.Conditions
		child = selection.Children()[0]
	}
	scan, ok := child.(*PhysicalMemTable)
	if !ok || scan.ExternalRead == nil || scan.ExternalJoinFilter != nil {
		return nil, ""
	}
	provider, ok := scan.ExternalScanPlanner().(scanapi.MetadataCountPlanner)
	if !ok {
		return nil, ""
	}
	label, eligible := provider.MetadataCountCandidate(scan.Schema(), scan.Columns, conditions)
	if !eligible {
		return nil, ""
	}
	return scan, label
}

// MetadataAggregateScan identifies a scalar MIN or MAX over one external scan.
// The provider must prove the result from complete file metrics, otherwise the
// executor keeps the ordinary aggregate path.
func (p *basePhysicalAgg) MetadataAggregateScan() (*PhysicalMemTable, string, scanapi.MetadataAggregate) {
	if len(p.GroupByItems) != 0 || len(p.AggFuncs) != 1 || len(p.Children()) != 1 {
		return nil, "", scanapi.MetadataAggregate{}
	}
	agg := p.AggFuncs[0]
	if (agg.Name != ast.AggFuncCount && agg.Name != ast.AggFuncMin && agg.Name != ast.AggFuncMax) || (agg.Mode != aggregation.CompleteMode && agg.Mode != aggregation.FinalMode) ||
		agg.HasDistinct || len(agg.OrderByItems) != 0 || len(agg.Args) != 1 {
		return nil, "", scanapi.MetadataAggregate{}
	}
	arg, ok := agg.Args[0].(*expression.Column)
	if !ok {
		return nil, "", scanapi.MetadataAggregate{}
	}

	child := p.Children()[0]
	var conditions []expression.Expression
	for {
		switch node := child.(type) {
		case *PhysicalSelection:
			if len(node.Children()) != 1 {
				return nil, "", scanapi.MetadataAggregate{}
			}
			conditions = node.Conditions
			child = node.Children()[0]
		case *PhysicalLimit:
			if len(node.Children()) != 1 {
				return nil, "", scanapi.MetadataAggregate{}
			}
			child = node.Children()[0]
		case *PhysicalTopN:
			if len(node.Children()) != 1 {
				return nil, "", scanapi.MetadataAggregate{}
			}
			child = node.Children()[0]
		case *PhysicalTableReader:
			child = node.GetTablePlan()
		default:
			goto unwrapped
		}
	}

unwrapped:
	scan, ok := child.(*PhysicalMemTable)
	if !ok || scan.ExternalRead == nil || scan.ExternalJoinFilter != nil {
		return nil, "", scanapi.MetadataAggregate{}
	}
	provider, ok := scan.ExternalScanPlanner().(scanapi.MetadataAggregatePlanner)
	if !ok {
		return nil, "", scanapi.MetadataAggregate{}
	}
	fieldID := int64(0)
	for i, column := range scan.Schema().Columns {
		if column.UniqueID == arg.UniqueID && i < len(scan.Columns) {
			fieldID = scan.Columns[i].ID
			break
		}
	}
	if fieldID == 0 {
		fieldID = arg.ID
	}
	if fieldID == 0 {
		return nil, "", scanapi.MetadataAggregate{}
	}
	label, eligible := provider.MetadataAggregateCandidate(scan.Schema(), scan.Columns, conditions, agg.Name, fieldID)
	if !eligible {
		return nil, "", scanapi.MetadataAggregate{}
	}
	return scan, label, scanapi.MetadataAggregate{Function: agg.Name, FieldID: fieldID}
}

// GetPlanCostVer1 prices external scans using file or snapshot statistics when available.
func (p *PhysicalMemTable) GetPlanCostVer1(taskType property.TaskType, option *optimizetrace.PlanCostOption) (float64, error) {
	if p.ExternalEstimate == nil {
		return p.physicalSchemaProducer.GetPlanCostVer1(taskType, option)
	}
	rows, bytes, files := p.externalScanCostInputs()
	vars := p.SCtx().GetSessionVars()
	return rows*vars.GetCPUFactor() + bytes*vars.GetNetworkFactor(p.Table) + files*vars.GetConcurrencyFactor(), nil
}

// GetPlanCostVer2 prices candidate data, decode work and file opens.
func (p *PhysicalMemTable) GetPlanCostVer2(taskType property.TaskType, option *optimizetrace.PlanCostOption) (costusage.CostVer2, error) {
	if p.ExternalEstimate == nil {
		return p.physicalSchemaProducer.GetPlanCostVer2(taskType, option)
	}
	rows, bytes, files := p.externalScanCostInputs()
	requestFactor := getTaskRequestFactorVer2(p, taskType)
	return costusage.SumCostVer2(
		netCostVer2(option, 1, bytes, getTaskNetFactorVer2(p, taskType)),
		scanCostVer2(option, rows, max(bytes/max(rows, 1), 2), getTaskScanFactorVer2(p, kv.TiKV, taskType)),
		costusage.NewCostVer2(option, requestFactor, files*requestFactor.Value,
			func() string {
				return fmt.Sprintf("%s(%v*%v)", p.ExternalEstimate.RequestCostLabel, files, requestFactor)
			}),
	), nil
}

func (p *PhysicalMemTable) externalScanCostInputs() (rows, bytes, files float64) {
	estimate := p.ExternalEstimate
	rows, bytes, files = float64(estimate.Rows), float64(estimate.ScanBytes), float64(estimate.Files)
	if bytes < 0 {
		bytes = float64(estimate.Bytes)
	}
	if bytes < 0 {
		bytes = rows * getAvgRowSize(p.StatsInfo(), p.Schema().Columns)
	}
	if files < 0 {
		files = 0
	}
	return rows, bytes, files
}

type externalJoinCandidate struct {
	scan     *PhysicalMemTable
	filter   externaltable.JoinFilter
	buildKey *expression.Column
	savings  externaltable.RuntimePruningEstimate
	netBytes float64
}

func (c externalJoinCandidate) betterThan(other externalJoinCandidate) bool {
	if other.scan == nil {
		return true
	}
	if (c.filter.Fallback == "") != (other.filter.Fallback == "") {
		return c.filter.Fallback == ""
	}
	if c.netBytes != other.netBytes {
		return c.netBytes > other.netBytes
	}
	if c.savings.FilesSaved != other.savings.FilesSaved {
		return c.savings.FilesSaved > other.savings.FilesSaved
	}
	// Resolve ties by field identity instead of the order of SQL conjuncts.
	if c.filter.FieldID != other.filter.FieldID {
		return c.filter.FieldID < other.filter.FieldID
	}
	if c.buildKey.ID != other.buildKey.ID {
		return c.buildKey.ID < other.buildKey.ID
	}
	return c.buildKey.UniqueID < other.buildKey.UniqueID
}

// externalJoinRuntimeTarget is side-effect free so competing physical plans
// can price the same scan without mutating a shared candidate.
func (p *PhysicalHashJoin) externalJoinRuntimeTarget() externalJoinCandidate {
	var best externalJoinCandidate
	if p.JoinType != logicalop.InnerJoin || p.storeTp == kv.TiFlash || len(p.Children()) != 2 ||
		len(p.EqualConditions) != len(p.LeftJoinKeys) || len(p.EqualConditions) != len(p.RightJoinKeys) ||
		len(p.NAEqualConditions) != 0 {
		return best
	}
	buildSide := p.InnerChildIdx
	if p.UseOuterToBuild {
		buildSide = 1 - buildSide
	}
	build := p.Children()[buildSide]
	if !isTiKVJoinFilterBuild(build) {
		return best
	}
	stats := build.StatsInfo()
	buildKeys, probeKeys := p.LeftJoinKeys, p.RightJoinKeys
	if buildSide == 1 {
		buildKeys, probeKeys = probeKeys, buildKeys
	}
	for i, cond := range p.EqualConditions {
		if cond.FuncName.L != ast.EQ {
			continue
		}
		scan, col := externalJoinFilterTarget(p.Children()[1-buildSide], probeKeys[i])
		if scan == nil || scan.ExternalJoinFilter != nil && scan.ExternalJoinFilter.JoinID != p.ID() {
			continue
		}
		estimate := scan.ExternalEstimate
		if estimate == nil || estimate.Pruning == nil {
			continue
		}
		provider, ok := scan.ExternalScanPlanner().(scanapi.RuntimeKeyPlanner)
		if !ok {
			continue
		}
		key := buildKeys[i]
		kind, compatible := provider.RuntimeJoinKeyKind(cond, key.RetType, probeKeys[i].RetType, col)
		if !compatible {
			continue
		}
		candidate := externalJoinCandidate{
			scan: scan, buildKey: key,
			filter: externaltable.JoinFilter{JoinID: p.ID(), KeyIndex: i, FieldID: col.ID, FieldName: col.Name.O, KeyKind: kind},
		}
		var rows, ndv float64
		var reliable bool
		if stats != nil {
			rows, ndv, reliable = stats.RowCount, min(stats.RowCount, stats.ColNDVs[key.UniqueID]), stats.StatsVersion != 0
		}
		candidate.filter.Fallback = estimate.Pruning.RuntimePruningFallback(col.ID, rows, ndv, reliable)
		if candidate.filter.Fallback == "" {
			candidate.savings = estimate.Pruning.RuntimePruningSavings(col.ID, rows, ndv, reliable)
			candidate.netBytes = candidate.savings.NetBytes(estimate.ScanBytes)
		}
		if candidate.betterThan(best) {
			best = candidate
		}
	}
	return best
}

func (p *PhysicalHashJoin) setExternalJoinFilter() {
	target := p.externalJoinRuntimeTarget()
	if target.scan != nil {
		target.scan.ExternalJoinFilter = &target.filter
	}
}

func (p *PhysicalHashJoin) externalJoinSavings() (*PhysicalMemTable, externaltable.RuntimePruningEstimate) {
	target := p.externalJoinRuntimeTarget()
	if target.savings.ByteFraction == 0 {
		return nil, externaltable.RuntimePruningEstimate{}
	}
	return target.scan, target.savings
}

func isTiKVJoinFilterBuild(plan base.PhysicalPlan) bool {
	switch p := plan.(type) {
	case *PhysicalTableReader:
		return p.StoreType == kv.TiKV
	case *PhysicalIndexReader, *PhysicalIndexLookUpReader, *PhysicalIndexMergeReader, *PointGetPlan, *BatchPointGetPlan:
		return true
	case *PhysicalSelection, *PhysicalProjection:
		return isTiKVJoinFilterBuild(plan.Children()[0])
	default:
		return false
	}
}

func externalJoinFilterTarget(plan base.PhysicalPlan, key *expression.Column) (*PhysicalMemTable, *model.ColumnInfo) {
	switch p := plan.(type) {
	case *PhysicalMemTable:
		if p.ExternalRead != nil {
			idx := p.Schema().ColumnIndex(key)
			if idx >= 0 {
				return p, p.Columns[idx]
			}
		}
	case *PhysicalSelection:
		for _, condition := range p.Conditions {
			if expression.IsMutableEffectsExpr(condition) {
				return nil, nil
			}
		}
		return externalJoinFilterTarget(p.Children()[0], key)
	case *PhysicalProjection:
		idx := p.Schema().ColumnIndex(key)
		if idx >= 0 {
			for _, expr := range p.Exprs {
				if _, ok := expr.(*expression.Column); !ok {
					return nil, nil
				}
			}
			return externalJoinFilterTarget(p.Children()[0], p.Exprs[idx].(*expression.Column))
		}
	}
	return nil, nil
}
