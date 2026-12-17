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
	"math"
	"slices"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
)

// RuntimePartitionFilter contains a complete set of source values for one
// equality key in the SQL join, identified by Iceberg field ID.
type RuntimePartitionFilter struct {
	FieldID   int
	Keys      []iceberg.Literal
	projected map[int32]*runtimeSpecFilter
}

// StableIntegerField limits safe metrics pruning to signed integer fields
// with the same physical type in all retained schemas. Added columns with
// defaults, promotions, and ambiguous encodings use the ordinary SQL path.
func (s *ScanSource) StableIntegerField(id int) iceberg.Type {
	typ := s.StableFieldType(id)
	if typ != (iceberg.Int32Type{}) && typ != (iceberg.Int64Type{}) {
		return nil
	}
	return typ
}

// StableFieldType returns the pinned physical type when all retained schemas
// have the same field and no initial defaults.
func (s *ScanSource) StableFieldType(id int) iceberg.Type {
	schema := s.Table.Schema()
	if s.snapshotID != 0 {
		var err error
		schema, err = s.Table.Scan(table.WithSnapshotID(s.snapshotID)).Projection()
		if err != nil {
			return nil
		}
	}
	field, ok := schema.FindFieldByID(id)
	if !ok || field.InitialDefault != nil {
		return nil
	}
	for _, old := range s.Table.Metadata().Schemas() {
		prev, found := old.FindFieldByID(id)
		if !found || prev.InitialDefault != nil || !prev.Type.Equals(field.Type) {
			return nil
		}
	}
	return field.Type
}

// MetricsIntegerField excludes partition source fields. Their existing
// projection rules (including wrap-around truncate) remain unchanged.
func (s *ScanSource) MetricsIntegerField(id int) iceberg.Type {
	typ := s.StableIntegerField(id)
	if typ == nil {
		return nil
	}
	for _, spec := range s.Table.Metadata().PartitionSpecs() {
		if len(spec.FieldsBySourceID(id)) != 0 {
			return nil
		}
	}
	return typ
}

// RuntimePartitionType returns the pinned field type if at least one table
// spec has a supported partition field. Specs that cannot prove a match or
// exclusion are handled conservatively per file at execution time.
func (s *ScanSource) RuntimePartitionType(fieldID int) iceberg.Type {
	typ, ok := s.Table.Schema().FindTypeByID(fieldID)
	if s.snapshotID != 0 {
		schema, err := s.Table.Scan(table.WithSnapshotID(s.snapshotID)).Projection()
		if err != nil {
			return nil
		}
		typ, ok = schema.FindTypeByID(fieldID)
	}
	if !ok {
		return nil
	}
	for _, spec := range s.Table.Metadata().PartitionSpecs() {
		for _, field := range spec.FieldsBySourceID(fieldID) {
			if runtimeTransformSupported(field, typ) {
				return typ
			}
		}
	}
	return nil
}

// identityRuntimePlanningFilter restores early manifest pruning for the original
// signed-integer case. Keep it narrow: a stable source type and an identity
// field in every retained spec, with no other transforms on that source.
func (s *ScanSource) identityRuntimePlanningFilter(f *RuntimePartitionFilter) iceberg.BooleanExpression {
	const maxKeys = 128
	if f == nil || len(f.Keys) == 0 || len(f.Keys) > maxKeys {
		return nil
	}
	typ := s.RuntimePartitionType(f.FieldID)
	if typ != (iceberg.Int32Type{}) && typ != (iceberg.Int64Type{}) {
		return nil
	}
	historical, safe := s.runtimeHistoricalTypes(f.FieldID, typ)
	if !safe || len(historical) != 1 {
		return nil
	}
	for _, spec := range s.Table.Metadata().PartitionSpecs() {
		fields := spec.FieldsBySourceID(f.FieldID)
		if len(fields) != 1 || len(fields[0].SourceIDs) != 1 {
			return nil
		}
		if _, identity := fields[0].Transform.(iceberg.IdentityTransform); !identity {
			return nil
		}
	}
	schema := s.Table.Schema()
	if s.snapshotID != 0 {
		var err error
		schema, err = s.Table.Scan(table.WithSnapshotID(s.snapshotID)).Projection()
		if err != nil {
			return nil
		}
	}
	field, found := schema.FindFieldByID(f.FieldID)
	if !found {
		return nil
	}
	for _, key := range f.Keys {
		if key.Type() != typ {
			return nil
		}
	}
	ref := iceberg.Reference(field.Name)
	// The manifest evaluator reduces a bound IN set to its extrema. Use
	// exact disjuncts for small sparse sets so a manifest between two keys
	// can still be skipped. Keep larger predicates compact like the baseline.
	const maxExactDisjuncts = 16
	if len(f.Keys) <= maxExactDisjuncts {
		var expr iceberg.BooleanExpression = iceberg.AlwaysFalse{}
		for _, key := range f.Keys {
			expr = iceberg.NewOr(expr, iceberg.LiteralPredicate(iceberg.OpEQ, ref, key))
		}
		return expr
	}
	return iceberg.SetPredicate(iceberg.OpIn, ref, f.Keys)
}

// countIdentityRuntimePartitions describes the planned work without trying to
// estimate how many tasks a separate unfiltered planning pass would produce.
func (s *ScanSource) countIdentityRuntimePartitions(tasks []table.FileScanTask, fieldID int) int {
	specs := make(map[int32]int)
	for _, spec := range s.Table.Metadata().PartitionSpecs() {
		if fields := spec.FieldsBySourceID(fieldID); len(fields) == 1 {
			specs[int32(spec.ID())] = fields[0].FieldID
		}
	}
	matched := make(map[runtimePartitionMatch]struct{})
	for _, task := range tasks {
		specID := task.File.SpecID()
		id, ok := specs[specID]
		if !ok {
			continue
		}
		raw := task.File.Partition()[id]
		var key int64
		switch v := raw.(type) {
		case int32:
			key = int64(v)
		case int64:
			key = v
		default:
			continue
		}
		matched[runtimePartitionMatch{specID: specID, value: runtimePartitionValue{number: key}}] = struct{}{}
	}
	return len(matched)
}

func runtimeTransformSupported(field iceberg.PartitionField, typ iceberg.Type) bool {
	if len(field.SourceIDs) != 1 {
		return false
	}
	switch typ.(type) {
	case iceberg.Int32Type, iceberg.Int64Type, iceberg.StringType:
		switch t := field.Transform.(type) {
		case iceberg.IdentityTransform:
			return true
		case iceberg.BucketTransform:
			return t.NumBuckets > 0 && t.NumBuckets <= math.MaxInt32
		case iceberg.TruncateTransform:
			// The library's integer truncation uses a remainder sum in the source
			// width. Do not use widths where that intermediate can overflow int32.
			return t.Width > 0 && t.Width <= 1<<30
		}
	case iceberg.DateType:
		switch field.Transform.(type) {
		case iceberg.IdentityTransform, iceberg.YearTransform, iceberg.MonthTransform, iceberg.DayTransform:
			return true
		}
	case iceberg.TimestampType, iceberg.TimestampTzType:
		switch field.Transform.(type) {
		case iceberg.HourTransform:
			return true
		}
	}
	return false
}

// Bound projection separately from raw-key collection. Many keys may fit into
// a small target set. A budget across specs keeps evolved tables bounded too.
const (
	maxRuntimePartitionsPerSpec = 128
	maxRuntimePartitions        = 4096
	maxRuntimeProjections       = 1 << 18
)

type runtimePartitionValue struct {
	number int64
	text   string
}

type runtimeSpecFilter struct {
	fieldID     int
	stringValue bool
	days        bool
	values      map[runtimePartitionValue]struct{}
}

func (f *runtimeSpecFilter) normalize(value any) (runtimePartitionValue, bool) {
	if f.stringValue {
		str, ok := value.(string)
		return runtimePartitionValue{text: str}, ok
	}
	switch v := value.(type) {
	case int32:
		return runtimePartitionValue{number: int64(v)}, true
	case int64:
		return runtimePartitionValue{number: v}, true
	case iceberg.Date:
		return runtimePartitionValue{number: int64(v)}, f.days
	default:
		return runtimePartitionValue{}, false
	}
}

// A spec may have been written under more than one schema. INT-to-BIGINT
// promotion is lossless in SQL but integer truncate can wrap differently at
// the signed minima. Union both projections (never assume the latest type).
func (s *ScanSource) runtimeHistoricalTypes(fieldID int, current iceberg.Type) ([]iceberg.Type, bool) {
	types := []iceberg.Type{current}
	for _, schema := range s.Table.Metadata().Schemas() {
		previous, ok := schema.FindTypeByID(fieldID)
		if !ok || slices.Contains(types, previous) {
			continue
		}
		if (current == (iceberg.Int32Type{}) || current == (iceberg.Int64Type{})) &&
			(previous == (iceberg.Int32Type{}) || previous == (iceberg.Int64Type{})) {
			types = append(types, previous)
		} else {
			return nil, false
		}
	}
	return types, true
}

func projectRuntimeSpec(field iceberg.PartitionField, candidates []iceberg.Type, keys []iceberg.Literal, limit int, operations *int) (*runtimeSpecFilter, bool) {
	f := &runtimeSpecFilter{fieldID: field.FieldID, values: make(map[runtimePartitionValue]struct{})}
	for _, typ := range candidates {
		if !runtimeTransformSupported(field, typ) {
			return nil, false
		}
		result := field.Transform.ResultType(typ)
		f.stringValue = result == (iceberg.StringType{})
		f.days = result == (iceberg.DateType{})
		for _, key := range keys {
			*operations = *operations - 1
			if *operations < 0 {
				return nil, true
			}
			literal := key
			if typ != key.Type() {
				// The Iceberg timestamp literal stores microseconds for both timezone
				// variants. Avoid an unnecessary cast that could change semantics.
				if typ != (iceberg.TimestampTzType{}) || key.Type() != (iceberg.TimestampType{}) {
					if typ == (iceberg.Int32Type{}) {
						if v, ok := key.Any().(int64); ok && (v < math.MinInt32 || v > math.MaxInt32) {
							continue
						}
					}
					var err error
					literal, err = key.To(typ)
					if err != nil {
						return nil, false
					}
				}
			}
			result := field.Transform.Apply(iceberg.Optional[iceberg.Literal]{Val: literal, Valid: true})
			if !result.Valid || result.Val == nil {
				return nil, false
			}
			value, ok := f.normalize(result.Val.Any())
			if !ok {
				return nil, false
			}
			f.values[value] = struct{}{}
			if len(f.values) > limit {
				return nil, true
			}
		}
	}
	return f, false
}

// pruneIntegerMetricTasks tests the exact keys against a file's inclusive
// min/max. A missing, malformed, or differently typed bound is not a proof.
// Preserve the original tasks and all their delete associations.
func pruneIntegerMetricTasks(ctx context.Context, tasks []table.FileScanTask, fieldID int, typ iceberg.Type, keys []iceberg.Literal, stats *ScanStats) []table.FileScanTask {
	if len(tasks) == 0 || len(keys) == 0 {
		return tasks
	}
	values := make([]int64, 0, len(keys))
	for _, key := range keys {
		if !key.Type().Equals(typ) {
			return tasks
		}
		switch v := key.Any().(type) {
		case int32:
			values = append(values, int64(v))
		case int64:
			values = append(values, v)
		default:
			return tasks
		}
	}
	slices.Sort(values)
	retained := make([]table.FileScanTask, 0, len(tasks))
	decisions := make(map[string]bool, len(tasks))
	hasComparableBounds := false
	for i, task := range tasks {
		if i%256 == 0 && ctx.Err() != nil {
			return tasks
		}
		id := task.File.FilePath()
		keep, known := decisions[id]
		if !known {
			keep = true
			f := task.File
			low, lowOK := estimateIntegerBound(typ, f.LowerBoundValues()[fieldID])
			high, highOK := estimateIntegerBound(typ, f.UpperBoundValues()[fieldID])
			if lowOK && highOK && low <= high {
				hasComparableBounds = true
				pos, _ := slices.BinarySearch(values, low)
				keep = pos < len(values) && values[pos] <= high
			}
			decisions[id] = keep
		}
		if keep {
			retained = append(retained, task)
		}
	}
	if stats != nil {
		stats.RuntimeFileMetrics = true
		switch {
		case !hasComparableBounds:
			stats.RuntimeFallback = "no comparable file metrics"
		case len(retained) == len(tasks):
			stats.RuntimeFallback = "high candidate coverage"
		default:
			stats.RuntimeDroppedTasks = len(tasks) - len(retained)
		}
	}
	return retained
}

type runtimePartitionMatch struct {
	specID int32
	value  runtimePartitionValue
}

func (s *ScanSource) pruneRuntimeTasks(ctx context.Context, tasks []table.FileScanTask, filter *RuntimePartitionFilter, stats *ScanStats) []table.FileScanTask {
	if filter.projected != nil {
		return selectRuntimePartitions(ctx, tasks, filter.projected, stats, false)
	}
	if len(tasks) == 0 || len(filter.Keys) == 0 {
		return tasks
	}
	current := s.RuntimePartitionType(filter.FieldID)
	if current == nil {
		if stats != nil {
			stats.RuntimeFallback = "no supported partition spec"
		}
		return tasks
	}
	candidates, safe := s.runtimeHistoricalTypes(filter.FieldID, current)
	if !safe {
		if stats != nil {
			stats.RuntimeFallback = "incompatible historical field types"
		}
		return tasks
	}
	// Only project specs present in statically selected work for this snapshot.
	bySpec := make(map[int32]*runtimeSpecFilter)
	for _, task := range tasks {
		bySpec[task.File.SpecID()] = nil
	}
	remaining, operations := maxRuntimePartitions, maxRuntimeProjections
	budgetHit := false
	for _, spec := range s.Table.Metadata().PartitionSpecs() {
		specID := int32(spec.ID())
		if _, needed := bySpec[specID]; !needed {
			continue
		}
		if ctx.Err() != nil {
			return tasks
		}
		for _, field := range spec.FieldsBySourceID(filter.FieldID) {
			f, hit := projectRuntimeSpec(field, candidates, filter.Keys, min(remaining, maxRuntimePartitionsPerSpec), &operations)
			budgetHit = budgetHit || hit
			if f != nil {
				bySpec[specID] = f
				remaining -= len(f.values)
				break
			}
		}
	}
	return selectRuntimePartitions(ctx, tasks, bySpec, stats, budgetHit)
}

func selectRuntimePartitions(ctx context.Context, tasks []table.FileScanTask, bySpec map[int32]*runtimeSpecFilter, stats *ScanStats, budgetHit bool) []table.FileScanTask {
	selected := make([]table.FileScanTask, 0, len(tasks))
	matched := make(map[runtimePartitionMatch]struct{})
	compared := false
	for i, task := range tasks {
		if i%256 == 0 && ctx.Err() != nil {
			return tasks
		}
		specID := task.File.SpecID()
		f := bySpec[specID]
		if f != nil {
			raw, present := task.File.Partition()[f.fieldID]
			if present && raw == nil {
				// Explicit NULL on a supported transform cannot satisfy EQ.
				// In contrast, a missing value does not prove anything.
				compared = true
				continue
			}
			if value, ok := f.normalize(raw); ok {
				compared = true
				if _, hit := f.values[value]; !hit {
					continue
				}
				matched[runtimePartitionMatch{specID, value}] = struct{}{}
			}
		}
		selected = append(selected, task)
	}
	if stats != nil {
		stats.RuntimePartitions = len(matched)
	}
	switch {
	case !compared:
		if stats != nil {
			stats.RuntimeFallback = "no comparable partition metadata"
			if budgetHit {
				stats.RuntimeFallback = "partition projection budget"
			}
		}
		return tasks
	case len(selected) == len(tasks) || len(tasks) >= 10 && len(tasks)-len(selected) <= len(tasks)/10:
		if stats != nil {
			stats.RuntimeFallback = "high candidate coverage"
		}
		return tasks
	}
	if stats != nil {
		stats.RuntimeDroppedTasks = len(tasks) - len(selected)
	}
	return selected
}
