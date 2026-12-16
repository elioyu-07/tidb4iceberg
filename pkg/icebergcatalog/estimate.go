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
	"errors"
	"math"
	"slices"
	"sync/atomic"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
)

const (
	maxEstimateFiles       = 512
	estimateTimeout        = 40 * time.Millisecond
	estimateMetadataBudget = 2 << 20
	estimateMinFileCharge  = 64 << 10
)

var errEstimateBudget = errors.New("Iceberg scan estimate exceeded its metadata budget")

// ScanEstimate describes candidate data files before applying row deletes or
// remaining SQL filters. Bytes and Rows describe the whole distinct files;
// ScanBytes describes planned byte ranges, not projected-column I/O. A
// snapshot-summary estimate does not know how many split tasks it will create.
type ScanEstimate struct {
	Rows, Bytes, Files int64
	Tasks, ScanBytes   int64
	FromFiles          bool
	Fallback           string
	// PartitionNDV is the distinct non-null identity-partition value count by Iceberg field ID.
	PartitionNDV map[int64]int64
	// MaxIdentityPartitionBytes is the largest candidate byte total for one key.
	MaxIdentityPartitionBytes map[int64]int64
	MaxIdentityPartitionFiles map[int64]int64
	// IntegerNDVUpper is an upper bound from complete file bounds,
	// not a histogram or a sum assumed to count distinct values exactly.
	IntegerNDVUpper map[int64]int64
	// SingletonIntegerFiles is a complete distribution only when every candidate
	// file contains a single known integer value for this nonpartitioned field.
	SingletonIntegerFiles map[int64]IntegerFileDistribution
	AllNonNull            map[int64]bool
	FilterCoversFiles     bool
}

// Estimate uses the selected snapshot summary, refining it with bounded manifest
// planning for eligible filters or integer identity partition columns in joins.
// A selective filter can prune manifests before any file entries are read, even
// when the full snapshot exceeds the file count budget.
// It never reads Parquet files or blocks query execution on a failed estimate.
func (s *ScanSource) Estimate(ctx context.Context, filter iceberg.BooleanExpression, joinColumns map[int64]struct{}) *ScanEstimate {
	snapshot := s.Snapshot()
	if snapshot == nil {
		return &ScanEstimate{}
	}
	if snapshot.Summary == nil {
		return nil
	}
	props := snapshot.Summary.Properties
	summary := &ScanEstimate{
		Rows:  props.GetInt64("total-records", -1),
		Bytes: props.GetInt64("total-files-size", -1),
		Files: props.GetInt64("total-data-files", -1),
		Tasks: -1, ScanBytes: props.GetInt64("total-files-size", -1),
	}
	deleteFiles := props.GetInt64("total-delete-files", 0)
	withinFileBudget := summary.Files >= 0 && deleteFiles >= 0 && summary.Files <= maxEstimateFiles-deleteFiles
	hasFilter := filter != nil && !filter.Equals(iceberg.AlwaysTrue{})
	if hasFilter || (withinFileBudget && (filter != nil || len(joinColumns) != 0)) {
		var partitionFields map[int64]map[int32]int
		if len(joinColumns) != 0 {
			partitionFields = s.integerIdentityPartitions(joinColumns)
		}
		selected, fallback := s.estimateFiles(ctx, filter, partitionFields, joinColumns)
		if selected != nil {
			return selected
		}
		summary.Fallback = fallback
	} else if len(joinColumns) != 0 {
		summary.Fallback = "snapshot file budget"
	}
	if summary.Rows < 0 {
		return nil
	}
	return summary
}

func (s *ScanSource) estimateFiles(ctx context.Context, filter iceberg.BooleanExpression, partitionFields map[int64]map[int32]int, joinColumns map[int64]struct{}) (*ScanEstimate, string) {
	ctx, cancel := context.WithTimeout(ctx, estimateTimeout)
	defer cancel()
	fsys, closer, err := openDataRoot(ctx, s.Config)
	if err != nil {
		return nil, "metadata unavailable"
	}
	defer closer.Close()
	remaining := &atomic.Int64{}
	remaining.Store(estimateMetadataBudget)
	fsys.estimateRemaining = remaining
	scan := s.pinnedTable(fsys).Scan(table.WithRowFilter(filter), table.WithSnapshotID(s.snapshotID), table.WithMaxConcurrency(1))
	defer scan.Close()
	tasks, err := scan.PlanFiles(ctx)
	switch {
	case ctx.Err() != nil:
		return nil, "planning deadline"
	case errors.Is(err, errEstimateBudget):
		return nil, "metadata budget"
	case err != nil:
		return nil, "metadata unavailable"
	}
	estimate := summarizeIcebergTasks(tasks)
	if estimate.Files > maxEstimateFiles {
		return nil, "candidate file budget"
	}
	if estimate.Rows < 0 {
		return nil, "invalid file row counts"
	}
	if len(partitionFields) != 0 {
		estimate.PartitionNDV, estimate.MaxIdentityPartitionBytes, estimate.MaxIdentityPartitionFiles = countIdentityPartitionValues(tasks, partitionFields)
	}
	estimate.FilterCoversFiles = filter != nil
	if len(joinColumns) != 0 {
		estimate.AllNonNull = make(map[int64]bool, len(joinColumns))
	}
	for id := range joinColumns {
		estimate.AllNonNull[id] = true
	}
	seen := make(map[string]struct{}, len(tasks))
	for _, task := range tasks {
		if _, exact := task.Residual.(iceberg.AlwaysTrue); !exact {
			estimate.FilterCoversFiles = false
		}
		path := task.File.FilePath()
		if _, visited := seen[path]; visited {
			continue
		}
		seen[path] = struct{}{}
		if task.File.Count() == 0 {
			continue
		}
		nulls := task.File.NullValueCounts()
		for id := range estimate.AllNonNull {
			if n, known := nulls[int(id)]; !known || n != 0 {
				delete(estimate.AllNonNull, id)
			}
		}
	}
	if len(joinColumns) != 0 && ctx.Err() == nil {
		stable := s.stableIntegerFields(joinColumns)
		estimate.IntegerNDVUpper = estimateIntegerNDV(tasks, stable, estimate.Rows)
		if estimate.Files <= 32 && estimate.FilterCoversFiles {
			estimate.SingletonIntegerFiles = singletonIntegerFiles(tasks, stable)
		}
	}
	if ctx.Err() != nil {
		return nil, "planning deadline"
	}
	return estimate, ""
}

func (s *ScanSource) stableIntegerFields(columns map[int64]struct{}) map[int64]iceberg.Type {
	schema, err := s.Table.Scan(table.WithSnapshotID(s.snapshotID)).Projection()
	if err != nil {
		return nil
	}
	stable := make(map[int64]iceberg.Type)
	historical := s.Table.Metadata().Schemas()
	for id := range columns {
		typ, ok := schema.FindTypeByID(int(id))
		if !ok || (typ != (iceberg.Int32Type{}) && typ != (iceberg.Int64Type{})) {
			continue
		}
		if slices.ContainsFunc(historical, func(old *iceberg.Schema) bool {
			other, found := old.FindTypeByID(int(id))
			return !found || !typ.Equals(other)
		}) {
			continue
		}
		stable[id] = typ
	}
	return stable
}

// IntegerFileDistribution is keyed by the source field, not transformed
// bucket number. The maxima are deliberately used instead of uniformity.
type IntegerFileDistribution struct{ Values, MaxFiles, MaxRows int64 }

func singletonIntegerFiles(tasks []table.FileScanTask, fields map[int64]iceberg.Type) map[int64]IntegerFileDistribution {
	type totals struct{ files, rows int64 }
	groups := make(map[int64]map[int64]totals, len(fields))
	for id := range fields {
		groups[id] = make(map[int64]totals)
	}
	seen := make(map[string]struct{}, len(tasks))
	for _, task := range tasks {
		file := task.File
		if _, ok := seen[file.FilePath()]; ok {
			continue
		}
		seen[file.FilePath()] = struct{}{}
		lows, highs := file.LowerBoundValues(), file.UpperBoundValues()
		for id, g := range groups {
			lo, okLo := estimateIntegerBound(fields[id], lows[int(id)])
			hi, okHi := estimateIntegerBound(fields[id], highs[int(id)])
			if !okLo || !okHi || lo != hi {
				delete(groups, id)
				continue
			}
			t := g[lo]
			t.files++
			t.rows = addIcebergEstimate(t.rows, file.Count())
			g[lo] = t
		}
	}
	result := make(map[int64]IntegerFileDistribution, len(groups))
	for id, g := range groups {
		m := IntegerFileDistribution{Values: int64(len(g))}
		for _, t := range g {
			if t.rows < 0 {
				m = IntegerFileDistribution{}
				break
			}
			m.MaxRows = max(m.MaxRows, t.rows)
			m.MaxFiles = max(m.MaxFiles, t.files)
		}
		if m.Values > 1 {
			result[id] = m
		}
	}
	return result
}

// estimateIntegerNDV uses an upper bound on the number of different integer
// keys: merge overlapping file ranges instead of counting each range twice.
// Only use a column if every retained file is covered by comparable metrics.
func estimateIntegerNDV(tasks []table.FileScanTask, fields map[int64]iceberg.Type, rows int64) map[int64]int64 {
	if rows <= 0 || len(fields) == 0 {
		return nil
	}
	type interval struct{ low, high int64 }
	intervals := make(map[int64][]interval, len(fields))
	seen := make(map[string]struct{}, len(tasks))
	files := 0
	for _, task := range tasks {
		file := task.File
		path := file.FilePath()
		if _, duplicated := seen[path]; duplicated {
			continue
		}
		seen[path] = struct{}{}
		if file.Count() == 0 {
			continue
		}
		files++
		lower, upper, nulls := file.LowerBoundValues(), file.UpperBoundValues(), file.NullValueCounts()
		for id, typ := range fields {
			if n, present := nulls[int(id)]; present && n == file.Count() {
				intervals[id] = append(intervals[id], interval{1, 0}) // all NULL: known empty interval
				continue
			}
			lo, okLo := estimateIntegerBound(typ, lower[int(id)])
			hi, okHi := estimateIntegerBound(typ, upper[int(id)])
			if okLo && okHi && lo <= hi {
				intervals[id] = append(intervals[id], interval{lo, hi})
			}
		}
	}
	result := make(map[int64]int64, len(intervals))
	for id, spans := range intervals {
		if len(spans) != files {
			continue
		}
		spans = slices.DeleteFunc(spans, func(x interval) bool { return x.low > x.high })
		slices.SortFunc(spans, func(a, b interval) int {
			if a.low < b.low {
				return -1
			}
			if a.low > b.low {
				return 1
			}
			return 0
		})
		var count int64
		var end int64
		for i, span := range spans {
			if i > 0 && span.high <= end {
				continue
			}
			if i > 0 && span.low <= end {
				span.low = end + 1
			}
			width := uint64(span.high) - uint64(span.low)
			if width >= uint64(rows-count) {
				count = rows
				break
			}
			count += int64(width) + 1
			end = span.high
		}
		result[id] = count
	}
	return result
}

func estimateIntegerBound(typ iceberg.Type, raw []byte) (int64, bool) {
	if len(raw) == 0 {
		return 0, false
	}
	value, err := iceberg.LiteralFromBytes(typ, raw)
	if err != nil {
		return 0, false
	}
	switch v := value.Any().(type) {
	case int32:
		return int64(v), true
	case int64:
		return v, true
	}
	return 0, false
}

// summarizeIcebergTasks counts file metadata once, even when only non-zero
// offsets are retained. Normally the planner returns disjoint ranges; for
// duplicate or overlapping input, cap the estimate at the containing file.
func summarizeIcebergTasks(tasks []table.FileScanTask) *ScanEstimate {
	type fileEstimate struct {
		size, span int64
		whole      bool
	}
	files := make(map[string]fileEstimate, len(tasks))
	estimate := &ScanEstimate{Tasks: int64(len(tasks)), FromFiles: true}
	for _, task := range tasks {
		key := task.File.FilePath()
		file, seen := files[key]
		if !seen {
			file.size = task.File.FileSizeBytes()
			estimate.Rows = addIcebergEstimate(estimate.Rows, task.File.Count())
			estimate.Bytes = addIcebergEstimate(estimate.Bytes, file.size)
		}
		if !file.whole {
			// Unknown ranges must not look like zero-cost scans.
			if task.Length <= 0 || task.Start < 0 || file.size < 0 || task.Start > file.size || task.Length > file.size-task.Start {
				file.whole = true
			} else {
				file.span += min(task.Length, file.size-file.span)
			}
		}
		files[key] = file
	}
	estimate.Files = int64(len(files))
	for _, file := range files {
		bytes := file.span
		if file.whole {
			bytes = file.size
		}
		estimate.ScanBytes = addIcebergEstimate(estimate.ScanBytes, bytes)
	}
	return estimate
}

func addIcebergEstimate(total, next int64) int64 {
	if total < 0 || next < 0 || next > math.MaxInt64-total {
		return -1
	}
	return total + next
}

// integerIdentityPartitions associates the source field with its partition
// field in each spec. Evolved specs can use different partition field IDs.
func (s *ScanSource) integerIdentityPartitions(columns map[int64]struct{}) map[int64]map[int32]int {
	schema, err := s.Table.Scan(table.WithSnapshotID(s.snapshotID)).Projection()
	if err != nil {
		return nil
	}
	fields := make(map[int64]map[int32]int)
	for _, spec := range s.Table.Metadata().PartitionSpecs() {
		for _, field := range spec.Fields() {
			if _, ok := field.Transform.(iceberg.IdentityTransform); !ok || len(field.SourceIDs) != 1 {
				continue
			}
			sourceID := int64(field.SourceIDs[0])
			if _, used := columns[sourceID]; !used {
				continue
			}
			typ, _ := schema.FindTypeByID(int(sourceID))
			switch typ.(type) {
			case iceberg.Int32Type, iceberg.Int64Type:
				if fields[sourceID] == nil {
					fields[sourceID] = make(map[int32]int)
				}
				fields[sourceID][int32(spec.ID())] = field.FieldID
			}
		}
	}
	return fields
}

func countIdentityPartitionValues(tasks []table.FileScanTask, fields map[int64]map[int32]int) (map[int64]int64, map[int64]int64, map[int64]int64) {
	type partitionSize struct{ bytes, files int64 }
	values := make(map[int64]map[int64]partitionSize, len(fields))
	for id := range fields {
		values[id] = make(map[int64]partitionSize)
	}
	seen := make(map[string]struct{}, len(tasks))
	for _, task := range tasks {
		path := task.File.FilePath()
		if _, duplicate := seen[path]; duplicate {
			continue
		}
		seen[path] = struct{}{}
		if len(values) == 0 {
			break
		}
		partition := task.File.Partition()
		for id, distinct := range values {
			partitionID, mapped := fields[id][task.File.SpecID()]
			value, present := partition[partitionID]
			if !mapped || !present {
				// An older spec or incomplete partition metadata cannot bound this field.
				delete(values, id)
				continue
			}
			var key int64
			switch value := value.(type) {
			case int32:
				key = int64(value)
			case int64:
				key = value
			case nil:
				// Null keys do not match an equality join.
				continue
			default:
				delete(values, id)
				continue
			}
			entry := distinct[key]
			entry.bytes = addIcebergEstimate(entry.bytes, task.File.FileSizeBytes())
			entry.files++
			distinct[key] = entry
		}
	}
	counts := make(map[int64]int64, len(values))
	maxBytes := make(map[int64]int64, len(values))
	maxFiles := make(map[int64]int64, len(values))
	for id, distinct := range values {
		counts[id] = int64(len(distinct))
		var maximum int64
		for _, value := range distinct {
			if value.bytes < 0 {
				maximum = -1
				break
			}
			maximum = max(maximum, value.bytes)
			maxFiles[id] = max(maxFiles[id], value.files)
		}
		if maximum > 0 {
			maxBytes[id] = maximum
		}
	}
	return counts, maxBytes, maxFiles
}

// RuntimePruningFallback decides whether to avoid the build wait for a known
// low-benefit candidate. An unknown build estimate leaves the decision to
// the bounded runtime collector. This does not change the physical join.
func (s *ScanEstimate) RuntimePruningFallback(fieldID int64, buildRows, buildNDV float64, reliable bool) string {
	if s == nil || s.Files < 0 || s.Bytes < 0 {
		return ""
	}
	if s.Files == 0 {
		return "empty candidate scan"
	}
	if !reliable || buildRows < 256 {
		return ""
	}
	// Conservative estimate of the serial wait, expressed as scan byte cost.
	const bytesPerBuildRow = 128
	if s.Files == 1 && float64(s.Bytes) < buildRows*bytesPerBuildRow {
		return "small candidate scan"
	}
	if ndv := s.PartitionNDV[fieldID]; ndv >= 4 {
		coverage := min(1, buildNDV/float64(ndv))
		// With enough estimated distinct keys to span every known partition,
		// there is no reliable reason to serialize build before probe.
		if coverage >= 1 {
			return "high estimated partition coverage"
		}
		avoidedBytes := float64(s.Bytes) * (1 - coverage)
		if coverage >= .9 && avoidedBytes < buildRows*bytesPerBuildRow {
			return "low estimated benefit"
		}
	}
	return ""
}

// RuntimePruningSavings estimates a conservative saving for small, reliably
// estimated key sets on integer identity-partitioned scans. Charge the most
// expensive partition for every prospective key; a skewed partition must not
// be priced as an average. This discounts only data-read cost, not metadata.
func (s *ScanEstimate) RuntimePruningSavings(fieldID int64, buildRows, buildNDV float64, reliable bool) (byteFraction, filesSaved, waitBytes float64) {
	if s == nil || !s.FromFiles || !reliable || s.Bytes <= 0 || s.ScanBytes <= 0 || s.Files < 2 ||
		buildRows <= 0 || buildNDV <= 0 || buildNDV > buildRows || buildRows > 4096 || math.IsNaN(buildRows) || math.IsNaN(buildNDV) {
		return 0, 0, 0
	}
	ndv, maxBytes := s.PartitionNDV[fieldID], s.MaxIdentityPartitionBytes[fieldID]
	keys := math.Ceil(buildNDV)
	if ndv < 2 || maxBytes <= 0 || s.MaxIdentityPartitionFiles[fieldID] <= 0 || keys >= float64(ndv) || keys > 128 {
		return 0, 0, 0
	}
	// Limit weighting until real measurements calibrate the cross-engine cost.
	ratio := min(.75, 1-float64(maxBytes)*keys/float64(s.Bytes))
	if ratio < .20 {
		return 0, 0, 0
	}
	// The build can no longer overlap the initial probe read. Account for its
	// serial wait and key handling using a byte-equivalent penalty.
	return ratio, max(0, float64(s.Files)-float64(s.MaxIdentityPartitionFiles[fieldID])*keys), buildRows*128 + keys*64
}
