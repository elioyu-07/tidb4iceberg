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
	"cmp"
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
	// integerKeyFileBounds bounds the files and bytes that any single key can
	// retain, using complete comparable integer metrics for the candidate files.
	integerKeyFileBounds map[int64]integerKeyFileBound
	AllNonNull           map[int64]bool
	FilterCoversFiles    bool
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
		estimateCtx, cancel := context.WithTimeout(ctx, estimateTimeout)
		defer cancel()
		selected, fallback := s.estimateFiles(estimateCtx, filter, partitionFields, joinColumns)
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
	if ctx.Err() != nil {
		return nil, "planning deadline"
	}
	fsys, closer, err := openDataRoot(ctx, s.Config)
	if err != nil {
		if ctx.Err() != nil {
			return nil, "planning deadline"
		}
		return nil, "metadata unavailable"
	}
	defer closer.Close()
	remaining := &atomic.Int64{}
	remaining.Store(estimateMetadataBudget)
	fsys.estimateRemaining = remaining
	fsys.estimateContext = ctx
	scan := s.pinnedTable(fsys).Scan(
		table.WithRowFilter(filter), table.WithSnapshotID(s.snapshotID),
		table.WithScanPlanningMode(table.ScanPlanningLocal), table.WithMaxConcurrency(1),
		table.WithMaxPlannedDataFiles(maxEstimateFiles),
	)
	defer scan.Close()
	tasks, err := scan.PlanFiles(ctx)
	switch {
	case ctx.Err() != nil:
		return nil, "planning deadline"
	case errors.Is(err, table.ErrScanPlanningFileLimit):
		return nil, "candidate file budget"
	case errors.Is(err, errEstimateBudget):
		return nil, "metadata budget"
	case err != nil:
		return nil, "metadata unavailable"
	}
	estimate := summarizeIcebergTasks(tasks)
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
		estimate.IntegerNDVUpper, estimate.integerKeyFileBounds = estimateIntegerFileStats(ctx, tasks, stable, estimate.Rows)
		// Only nonpartitioned fields use file bounds at runtime.
		for _, spec := range s.Table.Metadata().PartitionSpecs() {
			for _, field := range spec.Fields() {
				for _, id := range field.SourceIDs {
					delete(estimate.integerKeyFileBounds, int64(id))
				}
			}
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

type integerKeyFileBound struct{ files, bytes int64 }

type integerFileInterval struct{ low, high, bytes int64 }

// estimateIntegerFileStats uses complete file bounds for both the column NDV
// upper bound and the worst-case file coverage of one runtime key.
func estimateIntegerFileStats(ctx context.Context, tasks []table.FileScanTask, fields map[int64]iceberg.Type, rows int64) (map[int64]int64, map[int64]integerKeyFileBound) {
	if rows <= 0 || len(fields) == 0 {
		return nil, nil
	}
	intervals := make(map[int64][]integerFileInterval, len(fields))
	seen := make(map[string]struct{}, len(tasks))
	files := 0
	for _, task := range tasks {
		if ctx.Err() != nil {
			return nil, nil
		}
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
				intervals[id] = append(intervals[id], integerFileInterval{low: 1, high: 0})
				continue
			}
			lo, okLo := estimateIntegerBound(typ, lower[int(id)])
			hi, okHi := estimateIntegerBound(typ, upper[int(id)])
			if okLo && okHi && lo <= hi {
				intervals[id] = append(intervals[id], integerFileInterval{lo, hi, file.FileSizeBytes()})
			}
		}
	}
	ndv := make(map[int64]int64, len(intervals))
	coverage := make(map[int64]integerKeyFileBound)
	for id, spans := range intervals {
		if ctx.Err() != nil {
			return nil, nil
		}
		if len(spans) != files {
			continue
		}
		spans = slices.DeleteFunc(spans, func(x integerFileInterval) bool { return x.low > x.high })
		slices.SortFunc(spans, func(a, b integerFileInterval) int { return cmp.Compare(a.low, b.low) })
		// Runtime min/max pruning retains files without comparable bounds,
		// including all-NULL files. They can inform NDV but not this discount.
		if len(spans) > 1 && len(spans) == len(seen) {
			if bound := maxIntegerKeyFileCoverage(spans); bound.bytes > 0 {
				coverage[id] = bound
			}
		}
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
		ndv[id] = count
	}
	return ndv, coverage
}

// maxIntegerKeyFileCoverage sweeps inclusive file bounds. Charging the worst
// overlap for each build key avoids assuming a uniform file distribution.
func maxIntegerKeyFileCoverage(byLow []integerFileInterval) integerKeyFileBound {
	byHigh := slices.Clone(byLow)
	slices.SortFunc(byHigh, func(a, b integerFileInterval) int { return cmp.Compare(a.high, b.high) })
	var bound integerKeyFileBound
	var bytes int64
	end := 0
	for i, span := range byLow {
		for end < i && byHigh[end].high < span.low {
			bytes -= byHigh[end].bytes
			end++
		}
		bytes = addIcebergEstimate(bytes, span.bytes)
		if bytes < 0 {
			return integerKeyFileBound{}
		}
		bound.bytes = max(bound.bytes, bytes)
		bound.files = max(bound.files, int64(i+1-end))
	}
	return bound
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

// RuntimePruningEstimate contains the estimated reduction in data reads and
// file opens, and the cost of waiting for the build side in equivalent bytes.
type RuntimePruningEstimate struct {
	ByteFraction, FilesSaved, WaitBytes float64
}

// CostByteFraction retains the existing cap on discounts to physical plan cost.
func (e RuntimePruningEstimate) CostByteFraction() float64 {
	return min(.75, e.ByteFraction)
}

// NetBytes ranks pruning candidates using their estimated reading and waiting
// costs. File opens can distinguish keys with the same net byte savings.
func (e RuntimePruningEstimate) NetBytes(scanBytes int64) float64 {
	return max(0, float64(scanBytes)*e.ByteFraction-e.WaitBytes)
}

// RuntimePruningSavings prices a small, reliably estimated key set using
// identity partitions or complete integer file bounds. It charges the most
// expensive partition or file overlap for every prospective key.
func (s *ScanEstimate) RuntimePruningSavings(fieldID int64, buildRows, buildNDV float64, reliable bool) RuntimePruningEstimate {
	if s == nil || !s.FromFiles || !reliable || s.Bytes <= 0 || s.ScanBytes <= 0 || s.Files < 2 ||
		buildRows <= 0 || buildNDV <= 0 || buildNDV > buildRows || buildRows > 4096 || math.IsNaN(buildRows) || math.IsNaN(buildNDV) {
		return RuntimePruningEstimate{}
	}
	keys := math.Ceil(buildNDV)
	if keys > 128 {
		return RuntimePruningEstimate{}
	}
	partitionNDV := s.PartitionNDV[fieldID]
	bound := s.integerKeyFileBounds[fieldID]
	if partitionNDV > 0 {
		if partitionNDV < 2 || keys >= float64(partitionNDV) {
			return RuntimePruningEstimate{}
		}
		bound = integerKeyFileBound{s.MaxIdentityPartitionFiles[fieldID], s.MaxIdentityPartitionBytes[fieldID]}
	}
	if bound.bytes <= 0 || bound.files <= 0 {
		return RuntimePruningEstimate{}
	}
	ratio := 1 - float64(bound.bytes)*keys/float64(s.Bytes)
	if ratio < .20 {
		return RuntimePruningEstimate{}
	}
	return RuntimePruningEstimate{
		ByteFraction: ratio,
		FilesSaved:   max(0, float64(s.Files)-float64(bound.files)*keys),
		WaitBytes:    buildRows*128 + keys*64,
	}
}
