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

package icebergcatalog

import (
	"context"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/externaltable"
	"github.com/pingcap/tidb/pkg/externaltable/scanapi"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tipb/go-tipb"
)

// SourceName is the compatibility label used in EXPLAIN.
func (*ScanSource) SourceName() string { return "iceberg" }

// NewScanPlanner creates independent predicate state for this relation.
func (s *ScanSource) NewScanPlanner(ctx context.Context, joinInput bool) scanapi.Planner {
	return &icebergPredicateExtractor{ctx: ctx, source: s, joinInput: joinInput}
}

type icebergPredicateExtractor struct {
	ctx                context.Context
	source             *ScanSource
	filter             iceberg.BooleanExpression
	integerFilter      iceberg.BooleanExpression
	estimatePredicates []expression.Expression
	joinInput          bool
}

func (e *icebergPredicateExtractor) PlanFilters(opts scanapi.FilterOptions, schema *expression.Schema, names []*types.FieldName, predicates []expression.Expression) {
	e.filter = nil
	e.integerFilter = nil
	e.estimatePredicates = e.estimatePredicates[:0]
	for _, pred := range predicates {
		columnName := func(idx int) string { return names[idx].OrigColName.O }
		if !opts.Prepared {
			if filter := icebergTypedPredicate(e.source, schema, pred, columnName, opts.Location); filter != nil {
				e.filter = icebergAnd(e.filter, filter)
				continue
			}
		}
		if filter := icebergNonPartitionIntegerPredicate(e.source, schema, pred, columnName); filter != nil {
			if !opts.DisableIntegerPushdown && !opts.Prepared {
				e.integerFilter = icebergAnd(e.integerFilter, filter)
			}
			continue
		}
		if filter, exactDateComparison := icebergFilePredicate(e.source, schema, pred, columnName); filter != nil {
			if exactDateComparison {
				e.estimatePredicates = append(e.estimatePredicates, pred)
			}
			e.filter = icebergAnd(e.filter, filter)
		}
	}
}

func (e *icebergPredicateExtractor) EstimateExternalScan(columns []*model.ColumnInfo) *externaltable.ScanEstimate {
	var joinColumns map[int64]struct{}
	if e.joinInput {
		joinColumns = make(map[int64]struct{}, len(columns))
		for _, col := range columns {
			joinColumns[col.ID] = struct{}{}
		}
	}
	estimate := e.source.Estimate(e.ctx, icebergAnd(e.filter, e.integerFilter), joinColumns)
	if estimate == nil {
		return nil
	}
	return &externaltable.ScanEstimate{
		Rows: estimate.Rows, Bytes: estimate.Bytes, Files: estimate.Files,
		Tasks: estimate.Tasks, ScanBytes: estimate.ScanBytes, FromFiles: estimate.FromFiles, Fallback: estimate.Fallback,
		PartitionNDV: estimate.PartitionNDV, IntegerNDVUpper: estimate.IntegerNDVUpper,
		AllNonNull: estimate.AllNonNull, FilterCoversFiles: estimate.FilterCoversFiles, Pruning: estimate,
		RequestCostLabel: "icebergOpens",
	}
}

// SelectionCoveredByEstimate avoids charging generic selectivity again for DATE
// predicates already proven true by file metadata and known non-null columns.
// This only changes estimates; the original SQL Selection still executes.
func (e *icebergPredicateExtractor) SelectionCoveredByEstimate(est *externaltable.ScanEstimate, conditions []expression.Expression, ctx expression.EvalContext) bool {
	if est == nil || !est.FromFiles || len(conditions) == 0 {
		return false
	}
	for _, cond := range conditions {
		if est.FilterCoversFiles && slices.ContainsFunc(e.estimatePredicates, func(other expression.Expression) bool { return cond.Equal(ctx, other) }) {
			continue
		}
		if fn, ok := cond.(*expression.ScalarFunction); ok && fn.FuncName.L == ast.UnaryNot && len(fn.GetArgs()) == 1 {
			if isnull, ok := fn.GetArgs()[0].(*expression.ScalarFunction); ok && isnull.FuncName.L == ast.IsNull && len(isnull.GetArgs()) == 1 {
				if col, ok := isnull.GetArgs()[0].(*expression.Column); ok && est.AllNonNull[col.ID] {
					continue
				}
			}
		}
		return false
	}
	return true
}

// icebergFilePredicate translates a SQL comparison. The second result reports
// whether it was a DATE comparison eligible for metadata COUNT(*).
func icebergFilePredicate(source *ScanSource, schema *expression.Schema, pred expression.Expression, columnName func(int) string) (iceberg.BooleanExpression, bool) {
	comparison, ok := pred.(*expression.ScalarFunction)
	if ok && comparison.FuncName.L == ast.In {
		return icebergIntegerIn(source, schema, comparison, columnName), false
	}
	if !ok || len(comparison.GetArgs()) != 2 {
		return nil, false
	}
	op := comparison.FuncName.L
	lhs, rhs := comparison.GetArgs()[0], comparison.GetArgs()[1]
	if _, constant := lhs.(*expression.Constant); constant {
		lhs, rhs = rhs, lhs
		switch op {
		case ast.LT:
			op = ast.GT
		case ast.LE:
			op = ast.GE
		case ast.GT:
			op = ast.LT
		case ast.GE:
			op = ast.LE
		}
	}
	col, ok := lhs.(*expression.Column)
	if !ok {
		// Comparisons with DATETIME literals may widen a DATE to DATETIME.
		// This preserves its calendar date and appends a zero time of day.
		cast, castOK := lhs.(*expression.ScalarFunction)
		if !castOK || cast.FuncName.L != ast.Cast || cast.RetType.GetType() != mysql.TypeDatetime || len(cast.GetArgs()) != 1 {
			return nil, false
		}
		col, ok = cast.GetArgs()[0].(*expression.Column)
		if !ok || col.RetType.GetType() != mysql.TypeDate {
			return nil, false
		}
	}
	literal, ok := rhs.(*expression.Constant)
	if !ok || literal.DeferredExpr != nil || literal.ParamMarker != nil {
		return nil, false
	}
	idx := schema.ColumnIndex(col)
	if idx < 0 {
		return nil, false
	}
	ref := iceberg.Reference(columnName(idx))
	if col.RetType.GetType() == mysql.TypeDate {
		return icebergDatePredicate(op, ref, literal.Value), true
	}
	if literal.Value.Kind() != types.KindInt64 || mysql.HasUnsignedFlag(col.RetType.GetFlag()) {
		return nil, false
	}
	value := literal.Value.GetInt64()
	switch col.RetType.GetType() {
	case mysql.TypeLong:
		if value >= math.MinInt32 && value <= math.MaxInt32 {
			return icebergIntegerPredicate(source, int(col.ID), op, ref, int32(value), int32(math.MinInt32)), false
		}
	case mysql.TypeLonglong:
		return icebergIntegerPredicate(source, int(col.ID), op, ref, value, int64(math.MinInt64)), false
	}
	return nil, false
}

func icebergAnd(a, b iceberg.BooleanExpression) iceberg.BooleanExpression {
	if a == nil {
		return b
	}
	if b == nil {
		return a
	}
	return iceberg.NewAnd(a, b)
}

func icebergNonPartitionIntegerPredicate(source *ScanSource, schema *expression.Schema, pred expression.Expression, name func(int) string) iceberg.BooleanExpression {
	cmp, ok := pred.(*expression.ScalarFunction)
	if !ok {
		return nil
	}
	if cmp.FuncName.L == ast.In {
		return icebergIntegerIn(source, schema, cmp, name)
	}
	args := cmp.GetArgs()
	if len(args) != 2 {
		return nil
	}
	op := cmp.FuncName.L
	var left, right = args[0], args[1]
	if _, ok := left.(*expression.Constant); ok {
		left, right = right, left
		switch op {
		case ast.LT:
			op = ast.GT
		case ast.GT:
			op = ast.LT
		case ast.LE:
			op = ast.GE
		case ast.GE:
			op = ast.LE
		}
	}
	switch cmp.Function.PbCode() {
	case tipb.ScalarFuncSig_LTInt, tipb.ScalarFuncSig_LEInt, tipb.ScalarFuncSig_GTInt, tipb.ScalarFuncSig_GEInt:
	default:
		return nil
	}
	col, ok := left.(*expression.Column)
	c, constOK := right.(*expression.Constant)
	if !ok || !constOK || mysql.HasUnsignedFlag(col.RetType.GetFlag()) || c.DeferredExpr != nil || c.ParamMarker != nil || c.Value.Kind() != types.KindInt64 {
		return nil
	}
	idx := schema.ColumnIndex(col)
	if idx < 0 {
		return nil
	}
	ref := iceberg.Reference(name(idx))
	val := c.Value.GetInt64()
	switch source.MetricsIntegerField(int(col.ID)).(type) {
	case iceberg.Int32Type:
		if val >= math.MinInt32 && val <= math.MaxInt32 {
			return icebergOrderedPredicate(op, ref, int32(val))
		}
	case iceberg.Int64Type:
		return icebergOrderedPredicate(op, ref, val)
	}
	return nil
}

// Only accept SQL's exact signed integer IN signature. A coercion, parameter,
// or NULL follows the normal SQL filter rather than changing scan semantics.
func icebergIntegerIn(source *ScanSource, schema *expression.Schema, fn *expression.ScalarFunction, name func(int) string) iceberg.BooleanExpression {
	args := fn.GetArgs()
	if fn.Function.PbCode() != tipb.ScalarFuncSig_InInt || len(args) < 2 || len(args) > 33 {
		return nil
	}
	col, ok := args[0].(*expression.Column)
	if !ok || mysql.HasUnsignedFlag(col.RetType.GetFlag()) {
		return nil
	}
	idx := schema.ColumnIndex(col)
	if idx < 0 {
		return nil
	}
	typ := source.MetricsIntegerField(int(col.ID))
	if typ == nil {
		return nil
	}
	keys := make([]iceberg.Literal, 0, len(args)-1)
	for _, arg := range args[1:] {
		c, ok := arg.(*expression.Constant)
		if !ok || c.DeferredExpr != nil || c.ParamMarker != nil || c.Value.Kind() != types.KindInt64 {
			return nil
		}
		val := c.Value.GetInt64()
		if typ == (iceberg.Int32Type{}) {
			if val < math.MinInt32 || val > math.MaxInt32 {
				return nil
			}
			keys = append(keys, iceberg.NewLiteral(int32(val)))
		} else {
			keys = append(keys, iceberg.NewLiteral(val))
		}
	}
	return iceberg.SetPredicate(iceberg.OpIn, iceberg.Reference(name(idx)), keys)
}

func icebergIntegerPredicate[T int32 | int64](source *ScanSource, fieldID int, op string, ref iceberg.UnboundTerm, value, minimum T) iceberg.BooleanExpression {
	filter := icebergOrderedPredicate(op, ref, value)
	if filter == nil || op == ast.EQ {
		return filter
	}

	// Integer truncation rounds down. For widths that do not divide the
	// signed minimum, the first partition value wraps into the positive range.
	metadata := source.Table.Metadata()
	hasTruncate := false
	var wrapped int64
	for _, spec := range metadata.PartitionSpecs() {
		for _, field := range spec.FieldsBySourceID(fieldID) {
			if truncate, ok := field.Transform.(iceberg.TruncateTransform); ok {
				hasTruncate = true
				width := int64(truncate.Width)
				if int64(minimum) == math.MinInt32 && width > 1<<30 {
					// That width can overflow the intermediate remainder sum.
					return nil
				}
				wrapped = max(wrapped, -(int64(minimum) % width))
			}
		}
	}
	if !hasTruncate {
		return nil
	}
	if wrapped == 0 {
		return filter
	}
	if int64(minimum) == math.MinInt64 {
		for _, schema := range metadata.Schemas() {
			if typ, found := schema.FindTypeByID(fieldID); found && typ == (iceberg.Int32Type{}) {
				// An older INT partition may have wrapped at a different boundary.
				return nil
			}
		}
	}

	if op == ast.GT || op == ast.GE {
		if int64(value) < int64(minimum)+wrapped {
			return nil
		}
		return filter
	}
	// Retain every source value in the wrapped partition in the Iceberg
	// filter. TiDB still applies the original SQL predicate after scanning.
	// Skip the pushdown when that guard would substantially grow the filter.
	const maxWrappedValues = 128
	if wrapped > maxWrappedValues {
		return nil
	}
	values := make([]T, wrapped)
	for i := range values {
		values[i] = minimum + T(i)
	}
	return iceberg.NewOr(filter, iceberg.IsIn(ref, values...))
}

func icebergDatePredicate(op string, ref iceberg.UnboundTerm, literal types.Datum) iceberg.BooleanExpression {
	if literal.Kind() != types.KindMysqlTime {
		return nil
	}
	date := literal.GetMysqlTime()
	if (date.Type() != mysql.TypeDate && date.Type() != mysql.TypeDatetime) ||
		date.Hour() != 0 || date.Minute() != 0 || date.Second() != 0 || date.Microsecond() != 0 {
		return nil
	}
	instant, err := date.GoTime(time.UTC)
	if err != nil {
		return nil
	}
	return icebergOrderedPredicate(op, ref, iceberg.Date(instant.Unix()/86400))
}

func icebergOrderedPredicate[T iceberg.LiteralType](op string, ref iceberg.UnboundTerm, value T) iceberg.BooleanExpression {
	switch op {
	case ast.EQ:
		return iceberg.EqualTo(ref, value)
	case ast.LT:
		return iceberg.LessThan(ref, value)
	case ast.LE:
		return iceberg.LessThanEqual(ref, value)
	case ast.GT:
		return iceberg.GreaterThan(ref, value)
	case ast.GE:
		return iceberg.GreaterThanEqual(ref, value)
	}
	return nil
}

func (e *icebergPredicateExtractor) ExplainScan(scan scanapi.ExplainInput) string {
	info := "empty snapshot"
	if snapshot := e.source.Snapshot(); snapshot != nil {
		info = fmt.Sprintf("snapshot:%d", snapshot.SnapshotID)
	}
	if f := icebergAnd(e.filter, e.integerFilter); f != nil {
		info += ", file filter:" + f.String()
	}
	if filter := scan.JoinFilter; filter != nil {
		stage := "partition"
		if e.source.RuntimePartitionType(int(filter.FieldID)) == nil {
			stage = "file metrics"
		}
		info += ", runtime " + stage + " filter for " + filter.FieldName + " from HashJoin(Build)"
	}
	if estimate := scan.Estimate; estimate != nil {
		source := "snapshot"
		if estimate.FromFiles {
			source = "files"
		}
		info += fmt.Sprintf(", estimate:%s, est_data_rows:%d", source, estimate.Rows)
		if estimate.Fallback != "" {
			info += ", estimate fallback:" + estimate.Fallback
		}
		if estimate.Files >= 0 {
			info += fmt.Sprintf(", est_files:%d", estimate.Files)
		}
		if estimate.Tasks >= 0 {
			info += fmt.Sprintf(", est_scan_tasks:%d", estimate.Tasks)
		}
		if estimate.Bytes >= 0 {
			info += fmt.Sprintf(", est_data_bytes:%d", estimate.Bytes)
		}
		if estimate.ScanBytes >= 0 {
			info += fmt.Sprintf(", est_scan_bytes:%d", estimate.ScanBytes)
		}
		for _, col := range scan.Columns {
			if ndv, ok := estimate.PartitionNDV[col.ID]; ok {
				info += fmt.Sprintf(", est_partition_ndv(%s):%d", col.Name.O, ndv)
			} else if upper, ok := estimate.IntegerNDVUpper[col.ID]; ok {
				info += fmt.Sprintf(", est_ndv_upper(%s):%d", col.Name.O, upper)
			}
		}
	}
	return info
}

func (e *icebergPredicateExtractor) HasFilter() bool {
	return e.filter != nil || e.integerFilter != nil
}

func (e *icebergPredicateExtractor) BuildScan() scanapi.BatchPlan {
	return icebergBatchPlan{source: e.source, filter: icebergAnd(e.filter, e.integerFilter)}
}

// MetadataCountCandidate accepts only predicates the scan can prove from
// file metadata. The reader still verifies whole-file eligibility and deletes.
func (e *icebergPredicateExtractor) MetadataCountCandidate(schema *expression.Schema, columns []*model.ColumnInfo, conditions []expression.Expression) (string, bool) {
	const label = "iceberg metadata count candidate"
	pushed := icebergAnd(e.filter, e.integerFilter)
	if len(conditions) == 0 {
		return label, pushed == nil
	}

	var exact iceberg.BooleanExpression = iceberg.AlwaysTrue{}
	for _, condition := range conditions {
		filter, isDate := icebergFilePredicate(e.source, schema, condition, func(idx int) string {
			return columns[idx].Name.O
		})
		if filter == nil || !isDate {
			return "", false
		}
		exact = iceberg.NewAnd(exact, filter)
	}
	return label, pushed != nil && exact.Equals(pushed)
}

func (e *icebergPredicateExtractor) MetadataAggregateCandidate(_ *expression.Schema, columns []*model.ColumnInfo, conditions []expression.Expression, function string, fieldID int64) (string, bool) {
	const label = "iceberg metadata aggregate candidate"
	if (function != ast.AggFuncCount && function != ast.AggFuncMin && function != ast.AggFuncMax) || len(conditions) != 0 || e.filter != nil || e.integerFilter != nil {
		return "", false
	}
	for _, column := range columns {
		if column.ID != fieldID {
			continue
		}
		if function == ast.AggFuncCount {
			return label, true
		}
		typ := column.FieldType.GetType()
		return label, typ == mysql.TypeLong || typ == mysql.TypeLonglong
	}
	return "", false
}

// RuntimeJoinKeyKind validates that TiDB's equality semantics can safely
// attribute complete build keys to this Iceberg field.
func (e *icebergPredicateExtractor) RuntimeJoinKeyKind(cond *expression.ScalarFunction, build, probe *types.FieldType, source *model.ColumnInfo) (externaltable.JoinKeyKind, bool) {
	if probe.GetType() != source.FieldType.GetType() {
		return 0, false
	}
	typ := e.source.RuntimePartitionType(int(source.ID))
	if typ == nil {
		typ = e.source.MetricsIntegerField(int(source.ID))
	}
	cmp := cond.Function.PbCode()
	switch typ.(type) {
	case iceberg.Int32Type, iceberg.Int64Type:
		kind := externaltable.JoinKeyInt64
		if _, isInt32 := typ.(iceberg.Int32Type); isInt32 {
			kind = externaltable.JoinKeyInt32
		}
		return kind, cmp == tipb.ScalarFuncSig_EQInt && mysql.IsIntegerType(build.GetType()) && !mysql.HasUnsignedFlag(build.GetFlag()) && !mysql.HasUnsignedFlag(probe.GetFlag())
	case iceberg.StringType:
		// A binary collation may still ignore trailing spaces. Require byte-exact equality.
		chs, coll := cond.CharsetAndCollation()
		return externaltable.JoinKeyString, cmp == tipb.ScalarFuncSig_EQString && (types.IsTypeVarchar(build.GetType()) || types.IsTypeBlob(build.GetType())) &&
			(chs == "binary" && coll == "binary" || chs == "utf8mb4" && coll == "utf8mb4_0900_bin")
	case iceberg.DateType:
		return externaltable.JoinKeyDate, build.GetType() == mysql.TypeDate && cmp == tipb.ScalarFuncSig_EQTime
	case iceberg.TimestampType, iceberg.TimestampTzType:
		// Preserve full microsecond precision and keep wall-time and zoned reads distinct.
		kind := externaltable.JoinKeyTimestamp
		if _, withZone := typ.(iceberg.TimestampTzType); withZone {
			kind = externaltable.JoinKeyTimestampWithZone
		}
		return kind, build.GetType() == probe.GetType() && cmp == tipb.ScalarFuncSig_EQTime
	default:
		return 0, false
	}
}
