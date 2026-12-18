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
	"context"
	"fmt"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/externaltable"
	"github.com/pingcap/tidb/pkg/externaltable/scanapi"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
)

// buildExternalDataSource attaches the provider's bound reader to its scan plan.
func (b *PlanBuilder) buildExternalDataSource(ctx context.Context, resolved *resolve.TableNameW) (base.LogicalPlan, error) {
	user, host := auth.GetUserAndHostName(b.ctx.GetSessionVars().User)
	target := resolved.ExternalPrivilege
	b.visitInfo = append(b.visitInfo, visitInfo{
		privilege: mysql.SelectPriv, db: target.Database, table: resolved.TableInfo.Name.O,
		externalTableKey: target.Key,
		err:              plannererrors.ErrTableaccessDenied.GenWithStackByArgs("SELECT", user, host, resolved.Name.O),
	})
	read, ok := resolved.ExternalRead.(scanapi.BoundTable)
	if !ok {
		return nil, fmt.Errorf("external read %T does not provide scan planning", resolved.ExternalRead)
	}
	extractor := &externalPredicateExtractor{planner: read.NewScanPlanner(ctx, b.externalJoinDepth > 0)}
	scan, err := b.buildMemTable(ctx, resolved.Schema, resolved.TableInfo, resolved, extractor)
	if err != nil {
		return nil, err
	}
	for _, name := range scan.OutputNames() {
		name.SelectPrivilegeAtRelation = true
	}
	return scan, nil
}

// externalPredicateExtractor adapts the external contract to TiDB's existing
// mem-table planning extension. It never removes a SQL predicate.
type externalPredicateExtractor struct {
	planner scanapi.Planner
}

func (e *externalPredicateExtractor) Extract(ctx base.PlanContext, schema *expression.Schema, names []*types.FieldName, predicates []expression.Expression) []expression.Expression {
	vars := ctx.GetSessionVars()
	e.planner.PlanFilters(scanapi.FilterOptions{
		Location: vars.Location(), Prepared: vars.StmtCtx.InPreparedPlanBuilding,
		DisableIntegerPushdown: vars.DisableIcebergIntegerPushdown,
	}, schema, names, predicates)
	return predicates
}

func (e *externalPredicateExtractor) ExplainInfo(p base.PhysicalPlan) string {
	scan := p.(*PhysicalMemTable)
	return e.planner.ExplainScan(scanapi.ExplainInput{Columns: scan.Columns,
		Estimate: scan.ExternalEstimate, JoinFilter: scan.ExternalJoinFilter})
}

func (e *externalPredicateExtractor) EstimateExternalScan(columns []*model.ColumnInfo) *externaltable.ScanEstimate {
	if capability, ok := e.planner.(scanapi.ScanEstimator); ok {
		return capability.EstimateExternalScan(columns)
	}
	return nil
}

func (e *externalPredicateExtractor) SelectionCoveredByEstimate(est *externaltable.ScanEstimate, conditions []expression.Expression, ctx expression.EvalContext) bool {
	capability, ok := e.planner.(scanapi.EstimateCoverage)
	return ok && capability.SelectionCoveredByEstimate(est, conditions, ctx)
}

// ExternalScanPlanner returns the provider state associated with this scan.
func (p *PhysicalMemTable) ExternalScanPlanner() scanapi.Planner {
	if e, ok := p.Extractor.(*externalPredicateExtractor); ok {
		return e.planner
	}
	return nil
}

func (p *PhysicalMemTable) externalSourceName() string {
	if read, ok := p.ExternalRead.(scanapi.BoundTable); ok && read.SourceName() != "" {
		return read.SourceName()
	}
	return "external"
}

// explainExternalJoinSavings exposes the same inputs used by the physical
// cost model; this is an estimate, not an execution counter.
func (p *PhysicalHashJoin) explainExternalJoinSavings() string {
	scan, savings := p.externalJoinSavings()
	if scan == nil {
		return ""
	}
	_, bytes, _ := scan.externalScanCostInputs()
	return fmt.Sprintf(", %s candidate pruning: est_saved_files: %.0f, est_saved_bytes: %.0f, wait_cost_bytes: %.0f", scan.externalSourceName(), savings.FilesSaved, bytes*savings.CostByteFraction(), savings.WaitBytes)
}
