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
	"math"

	"github.com/apache/iceberg-go"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/types"
)

type icebergPredicateExtractor struct {
	filter iceberg.BooleanExpression
}

func (e *icebergPredicateExtractor) Extract(_ base.PlanContext, schema *expression.Schema, names []*types.FieldName, predicates []expression.Expression) []expression.Expression {
	e.filter = nil
	for _, pred := range predicates {
		eq, ok := pred.(*expression.ScalarFunction)
		if !ok || eq.FuncName.L != ast.EQ || len(eq.GetArgs()) != 2 {
			continue
		}
		lhs, rhs := eq.GetArgs()[0], eq.GetArgs()[1]
		if _, constant := lhs.(*expression.Constant); constant {
			lhs, rhs = rhs, lhs
		}
		col, hasColumn := lhs.(*expression.Column)
		literal, hasLiteral := rhs.(*expression.Constant)
		if !hasColumn || !hasLiteral || literal.DeferredExpr != nil || literal.ParamMarker != nil ||
			literal.Value.Kind() != types.KindInt64 {
			continue
		}
		idx := schema.ColumnIndex(col)
		if idx < 0 {
			continue
		}
		ref := iceberg.Reference(names[idx].OrigColName.O)
		value := literal.Value.GetInt64()
		var filter iceberg.BooleanExpression
		switch col.RetType.GetType() {
		case mysql.TypeLong:
			if value < math.MinInt32 || value > math.MaxInt32 {
				continue
			}
			filter = iceberg.EqualTo(ref, int32(value))
		case mysql.TypeLonglong:
			filter = iceberg.EqualTo(ref, value)
		default:
			continue
		}
		if e.filter == nil {
			e.filter = filter
		} else {
			e.filter = iceberg.NewAnd(e.filter, filter)
		}
	}
	// Keep TiDB's predicate as the final SQL evaluation.
	return predicates
}

func (e *icebergPredicateExtractor) ExplainInfo(p base.PhysicalPlan) string {
	scan := p.(*PhysicalMemTable)
	info := "empty snapshot"
	if snapshot := scan.IcebergScan.Table.CurrentSnapshot(); snapshot != nil {
		info = fmt.Sprintf("snapshot:%d", snapshot.SnapshotID)
	}
	if e.filter != nil {
		info += ", file filter:" + e.filter.String()
	}
	return info
}

// IcebergFilter returns the exact integer equalities eligible for file pruning.
func (p *PhysicalMemTable) IcebergFilter() iceberg.BooleanExpression {
	if extractor, ok := p.Extractor.(*icebergPredicateExtractor); ok {
		return extractor.filter
	}
	return nil
}
