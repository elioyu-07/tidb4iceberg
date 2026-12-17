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
	"math"
	"slices"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/expression/aggregation"
	"github.com/pingcap/tidb/pkg/icebergcatalog"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
	"github.com/pingcap/tidb/pkg/planner/property"
	"github.com/pingcap/tidb/pkg/planner/util/costusage"
	"github.com/pingcap/tidb/pkg/planner/util/optimizetrace"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/dbterror/plannererrors"
	"github.com/pingcap/tipb/go-tipb"
)

// buildExternalDataSource attaches the provider's bound reader to its scan plan.
func (b *PlanBuilder) buildExternalDataSource(ctx context.Context, resolved *resolve.TableNameW) (base.LogicalPlan, error) {
	source, ok := resolved.ExternalRead.(*icebergcatalog.ScanSource)
	if !ok {
		return nil, fmt.Errorf("unsupported external scan binding %T", resolved.ExternalRead)
	}
	user, host := auth.GetUserAndHostName(b.ctx.GetSessionVars().User)
	target := resolved.ExternalPrivilege
	b.visitInfo = append(b.visitInfo, visitInfo{
		privilege: mysql.SelectPriv, db: target.Database, table: resolved.TableInfo.Name.O,
		externalTableKey: target.Key,
		err:              plannererrors.ErrTableaccessDenied.GenWithStackByArgs("SELECT", user, host, resolved.Name.O),
	})
	scan, err := b.buildMemTable(ctx, resolved.Schema, resolved.TableInfo, source)
	if err != nil {
		return nil, err
	}
	for _, name := range scan.OutputNames() {
		name.SelectPrivilegeAtRelation = true
	}
	return scan, nil
}

type icebergPredicateExtractor struct {
	ctx                context.Context
	source             *icebergcatalog.ScanSource
	filter             iceberg.BooleanExpression
	integerFilter      iceberg.BooleanExpression
	estimatePredicates []expression.Expression
	joinInput          bool
}

func (e *icebergPredicateExtractor) Extract(ctx base.PlanContext, schema *expression.Schema, names []*types.FieldName, predicates []expression.Expression) []expression.Expression {
	e.filter = nil
	e.integerFilter = nil
	e.estimatePredicates = e.estimatePredicates[:0]
	for _, pred := range predicates {
		columnName := func(idx int) string { return names[idx].OrigColName.O }
		if !ctx.GetSessionVars().StmtCtx.InPreparedPlanBuilding {
			if filter := icebergTypedPredicate(e.source, schema, pred, columnName, ctx.GetSessionVars().Location()); filter != nil {
				e.filter = icebergAnd(e.filter, filter)
				continue
			}
		}
		if filter := icebergNonPartitionIntegerPredicate(e.source, schema, pred, columnName); filter != nil {
			if !ctx.GetSessionVars().DisableIcebergIntegerPushdown && !ctx.GetSessionVars().StmtCtx.InPreparedPlanBuilding {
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
	// Keep TiDB's predicate as the final SQL evaluation.
	return predicates
}

func (e *icebergPredicateExtractor) EstimateIcebergScan(source *icebergcatalog.ScanSource, columns []*model.ColumnInfo) *icebergcatalog.ScanEstimate {
	var joinColumns map[int64]struct{}
	if e.joinInput {
		joinColumns = make(map[int64]struct{}, len(columns))
		for _, col := range columns {
			joinColumns[col.ID] = struct{}{}
		}
	}
	return source.Estimate(e.ctx, icebergAnd(e.filter, e.integerFilter), joinColumns)
}

// IcebergSelectionCovers avoids charging generic selectivity again for DATE
// predicates already proven true by file metadata and known non-null columns.
// This only changes estimates; the original SQL Selection still executes.
func (e *icebergPredicateExtractor) IcebergSelectionCovers(est *icebergcatalog.ScanEstimate, conditions []expression.Expression, ctx expression.EvalContext) bool {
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
func icebergFilePredicate(source *icebergcatalog.ScanSource, schema *expression.Schema, pred expression.Expression, columnName func(int) string) (iceberg.BooleanExpression, bool) {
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

func icebergNonPartitionIntegerPredicate(source *icebergcatalog.ScanSource, schema *expression.Schema, pred expression.Expression, name func(int) string) iceberg.BooleanExpression {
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
func icebergIntegerIn(source *icebergcatalog.ScanSource, schema *expression.Schema, fn *expression.ScalarFunction, name func(int) string) iceberg.BooleanExpression {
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

func icebergIntegerPredicate[T int32 | int64](source *icebergcatalog.ScanSource, fieldID int, op string, ref iceberg.UnboundTerm, value, minimum T) iceberg.BooleanExpression {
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

func (e *icebergPredicateExtractor) ExplainInfo(p base.PhysicalPlan) string {
	scan := p.(*PhysicalMemTable)
	info := "empty snapshot"
	if snapshot := scan.IcebergScan.Snapshot(); snapshot != nil {
		info = fmt.Sprintf("snapshot:%d", snapshot.SnapshotID)
	}
	if f := icebergAnd(e.filter, e.integerFilter); f != nil {
		info += ", file filter:" + f.String()
	}
	if filter := scan.IcebergJoinFilter; filter != nil {
		stage := "partition"
		if scan.IcebergScan.RuntimePartitionType(int(filter.Column.ID)) == nil {
			stage = "file metrics"
		}
		info += ", runtime " + stage + " filter for " + filter.Column.Name.O + " from HashJoin(Build)"
	}
	if estimate := scan.IcebergEstimate; estimate != nil {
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

// IcebergFilter returns the SQL comparisons eligible for file pruning.
func (p *PhysicalMemTable) IcebergFilter() iceberg.BooleanExpression {
	if extractor, ok := p.Extractor.(*icebergPredicateExtractor); ok {
		return icebergAnd(extractor.filter, extractor.integerFilter)
	}
	return nil
}

// IcebergMetadataCountScan identifies a single Iceberg scan under a complete
// COUNT(*) aggregation. The scan must know all SQL predicates before it can
// prove at execution time that every selected file contributes its full count.
func (p *basePhysicalAgg) IcebergMetadataCountScan() *PhysicalMemTable {
	if len(p.GroupByItems) != 0 || len(p.AggFuncs) != 1 || len(p.Children()) != 1 {
		return nil
	}
	count := p.AggFuncs[0]
	if count.Name != ast.AggFuncCount || count.Mode != aggregation.CompleteMode ||
		count.HasDistinct || len(count.OrderByItems) != 0 || len(count.Args) != 1 {
		return nil
	}
	// The parser represents COUNT(*) using the constant integer 1.
	arg, ok := count.Args[0].(*expression.Constant)
	if !ok || arg.DeferredExpr != nil || arg.ParamMarker != nil ||
		arg.Value.Kind() != types.KindInt64 || arg.Value.GetInt64() != 1 {
		return nil
	}

	child := p.Children()[0]
	var conditions []expression.Expression
	if selection, ok := child.(*PhysicalSelection); ok {
		if len(selection.Children()) != 1 {
			return nil
		}
		conditions = selection.Conditions
		child = selection.Children()[0]
	}
	scan, ok := child.(*PhysicalMemTable)
	if !ok || scan.IcebergScan == nil || scan.IcebergJoinFilter != nil {
		return nil
	}
	pushed := scan.IcebergFilter()
	if len(conditions) == 0 {
		if pushed == nil {
			return scan
		}
		return nil
	}

	var exact iceberg.BooleanExpression = iceberg.AlwaysTrue{}
	for _, condition := range conditions {
		filter, isDate := icebergFilePredicate(scan.IcebergScan, scan.Schema(), condition, func(idx int) string {
			return scan.Columns[idx].Name.O
		})
		if filter == nil || !isDate {
			return nil
		}
		exact = iceberg.NewAnd(exact, filter)
	}
	if pushed == nil || !exact.Equals(pushed) {
		return nil
	}
	return scan
}

// GetPlanCostVer1 prices Iceberg scans using snapshot statistics when available.
func (p *PhysicalMemTable) GetPlanCostVer1(taskType property.TaskType, option *optimizetrace.PlanCostOption) (float64, error) {
	if p.IcebergEstimate == nil {
		return p.physicalSchemaProducer.GetPlanCostVer1(taskType, option)
	}
	rows, bytes, files := p.icebergCostInputs()
	vars := p.SCtx().GetSessionVars()
	return rows*vars.GetCPUFactor() + bytes*vars.GetNetworkFactor(p.Table) + files*vars.GetConcurrencyFactor(), nil
}

// GetPlanCostVer2 prices candidate data, decode work and file opens.
func (p *PhysicalMemTable) GetPlanCostVer2(taskType property.TaskType, option *optimizetrace.PlanCostOption) (costusage.CostVer2, error) {
	if p.IcebergEstimate == nil {
		return p.physicalSchemaProducer.GetPlanCostVer2(taskType, option)
	}
	rows, bytes, files := p.icebergCostInputs()
	requestFactor := getTaskRequestFactorVer2(p, taskType)
	return costusage.SumCostVer2(
		netCostVer2(option, 1, bytes, getTaskNetFactorVer2(p, taskType)),
		scanCostVer2(option, rows, max(bytes/max(rows, 1), 2), getTaskScanFactorVer2(p, kv.TiKV, taskType)),
		costusage.NewCostVer2(option, requestFactor, files*requestFactor.Value,
			func() string { return fmt.Sprintf("icebergOpens(%v*%v)", files, requestFactor) }),
	), nil
}

func (p *PhysicalMemTable) icebergCostInputs() (rows, bytes, files float64) {
	estimate := p.IcebergEstimate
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

// explainIcebergJoinSavings exposes the same inputs used by the physical
// cost model; this is an estimate, not an execution counter.
func (p *PhysicalHashJoin) explainIcebergJoinSavings() string {
	scan, savings := p.icebergJoinSavings()
	if scan == nil {
		return ""
	}
	_, bytes, _ := scan.icebergCostInputs()
	return fmt.Sprintf(", iceberg candidate pruning: est_saved_files: %.0f, est_saved_bytes: %.0f, wait_cost_bytes: %.0f", savings.FilesSaved, bytes*savings.CostByteFraction(), savings.WaitBytes)
}

// IcebergJoinFilter describes one safe equality on the physical HashJoin and
// the Iceberg field ID and type that its build keys can constrain.
type IcebergJoinFilter struct {
	JoinID     int
	KeyIndex   int
	Column     *model.ColumnInfo
	SourceType iceberg.Type
	Fallback   string // nonempty when the optimizer expects no benefit from waiting
}

type icebergJoinCandidate struct {
	scan     *PhysicalMemTable
	filter   IcebergJoinFilter
	buildKey *expression.Column
	savings  icebergcatalog.RuntimePruningEstimate
	netBytes float64
}

func (c icebergJoinCandidate) betterThan(other icebergJoinCandidate) bool {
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
	if c.filter.Column.ID != other.filter.Column.ID {
		return c.filter.Column.ID < other.filter.Column.ID
	}
	if c.buildKey.ID != other.buildKey.ID {
		return c.buildKey.ID < other.buildKey.ID
	}
	return c.buildKey.UniqueID < other.buildKey.UniqueID
}

// icebergJoinRuntimeTarget is side-effect free so competing physical plans
// can price the same scan without mutating a shared candidate.
func (p *PhysicalHashJoin) icebergJoinRuntimeTarget() icebergJoinCandidate {
	var best icebergJoinCandidate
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
		scan, col := icebergJoinFilterTarget(p.Children()[1-buildSide], probeKeys[i])
		if scan == nil || scan.IcebergJoinFilter != nil && scan.IcebergJoinFilter.JoinID != p.ID() {
			continue
		}
		typ := scan.IcebergScan.RuntimePartitionType(int(col.ID))
		if typ == nil {
			typ = scan.IcebergScan.MetricsIntegerField(int(col.ID))
		}
		key := buildKeys[i]
		if typ == nil || !icebergJoinKeyCompatible(cond, typ, key.RetType, probeKeys[i].RetType, &col.FieldType) {
			continue
		}
		candidate := icebergJoinCandidate{
			scan: scan, buildKey: key,
			filter: IcebergJoinFilter{JoinID: p.ID(), KeyIndex: i, Column: col, SourceType: typ},
		}
		estimate := scan.IcebergEstimate
		var rows, ndv float64
		var reliable bool
		if stats != nil {
			rows, ndv, reliable = stats.RowCount, min(stats.RowCount, stats.ColNDVs[key.UniqueID]), stats.StatsVersion != 0
		}
		candidate.filter.Fallback = estimate.RuntimePruningFallback(col.ID, rows, ndv, reliable)
		if candidate.filter.Fallback == "" && estimate != nil {
			candidate.savings = estimate.RuntimePruningSavings(col.ID, rows, ndv, reliable)
			candidate.netBytes = candidate.savings.NetBytes(estimate.ScanBytes)
		}
		if candidate.betterThan(best) {
			best = candidate
		}
	}
	return best
}

func (p *PhysicalHashJoin) setIcebergJoinFilter() {
	target := p.icebergJoinRuntimeTarget()
	if target.scan != nil {
		target.scan.IcebergJoinFilter = &target.filter
	}
}

func (p *PhysicalHashJoin) icebergJoinSavings() (*PhysicalMemTable, icebergcatalog.RuntimePruningEstimate) {
	target := p.icebergJoinRuntimeTarget()
	if target.savings.ByteFraction == 0 {
		return nil, icebergcatalog.RuntimePruningEstimate{}
	}
	return target.scan, target.savings
}

func icebergJoinKeyCompatible(cond *expression.ScalarFunction, typ iceberg.Type, build, probe, source *types.FieldType) bool {
	if probe.GetType() != source.GetType() {
		return false
	}
	cmp := cond.Function.PbCode()
	switch typ.(type) {
	case iceberg.Int32Type, iceberg.Int64Type:
		return cmp == tipb.ScalarFuncSig_EQInt && mysql.IsIntegerType(build.GetType()) && !mysql.HasUnsignedFlag(build.GetFlag()) && !mysql.HasUnsignedFlag(probe.GetFlag())
	case iceberg.StringType:
		// SQL *_bin does not necessarily compare by exact bytes: utf8mb4_bin
		// ignores trailing spaces. Require a verified no-padding comparator.
		chs, coll := cond.CharsetAndCollation()
		return cmp == tipb.ScalarFuncSig_EQString && (types.IsTypeVarchar(build.GetType()) || types.IsTypeBlob(build.GetType())) &&
			(chs == "binary" && coll == "binary" || chs == "utf8mb4" && coll == "utf8mb4_0900_bin")
	case iceberg.DateType:
		return build.GetType() == mysql.TypeDate && cmp == tipb.ScalarFuncSig_EQTime
	case iceberg.TimestampType, iceberg.TimestampTzType:
		// Both use microseconds; different declared fsp values are fine because
		// the collector uses full stored precision. Do not mix the two SQL types.
		return build.GetType() == probe.GetType() && cmp == tipb.ScalarFuncSig_EQTime
	default:
		return false
	}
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

func icebergJoinFilterTarget(plan base.PhysicalPlan, key *expression.Column) (*PhysicalMemTable, *model.ColumnInfo) {
	switch p := plan.(type) {
	case *PhysicalMemTable:
		if p.IcebergScan != nil {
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
		return icebergJoinFilterTarget(p.Children()[0], key)
	case *PhysicalProjection:
		idx := p.Schema().ColumnIndex(key)
		if idx >= 0 {
			for _, expr := range p.Exprs {
				if _, ok := expr.(*expression.Column); !ok {
					return nil, nil
				}
			}
			return icebergJoinFilterTarget(p.Children()[0], p.Exprs[idx].(*expression.Column))
		}
	}
	return nil, nil
}
