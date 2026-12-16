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
	// PartitionNDV is the distinct non-null identity-partition value count by Iceberg field ID.
	PartitionNDV map[int64]int64
}

// Estimate uses the selected snapshot summary, refining it with bounded manifest
// planning for eligible filters or integer identity partition columns in joins.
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
	if summary.Files >= 0 && deleteFiles >= 0 && summary.Files <= maxEstimateFiles-deleteFiles {
		var partitionFields map[int64]map[int32]int
		if len(joinColumns) != 0 {
			partitionFields = s.integerIdentityPartitions(joinColumns)
		}
		if filter != nil || len(partitionFields) != 0 {
			if selected := s.estimateFiles(ctx, filter, partitionFields); selected != nil && selected.Rows >= 0 {
				return selected
			}
		}
	}
	if summary.Rows < 0 {
		return nil
	}
	return summary
}

func (s *ScanSource) estimateFiles(ctx context.Context, filter iceberg.BooleanExpression, partitionFields map[int64]map[int32]int) *ScanEstimate {
	ctx, cancel := context.WithTimeout(ctx, estimateTimeout)
	defer cancel()
	fsys, closer, err := openDataRoot(ctx, s.Config)
	if err != nil {
		return nil
	}
	defer closer.Close()
	remaining := &atomic.Int64{}
	remaining.Store(estimateMetadataBudget)
	fsys.estimateRemaining = remaining
	scan := s.pinnedTable(fsys).Scan(table.WithRowFilter(filter), table.WithSnapshotID(s.snapshotID), table.WithMaxConcurrency(1))
	defer scan.Close()
	tasks, err := scan.PlanFiles(ctx)
	if err != nil || ctx.Err() != nil {
		return nil
	}
	estimate := summarizeIcebergTasks(tasks)
	if len(partitionFields) != 0 {
		estimate.PartitionNDV = countIdentityPartitionValues(tasks, partitionFields)
	}
	return estimate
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

func countIdentityPartitionValues(tasks []table.FileScanTask, fields map[int64]map[int32]int) map[int64]int64 {
	values := make(map[int64]map[int64]struct{}, len(fields))
	for id := range fields {
		values[id] = make(map[int64]struct{})
	}
	for _, task := range tasks {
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
			switch value := value.(type) {
			case int32:
				distinct[int64(value)] = struct{}{}
			case int64:
				distinct[value] = struct{}{}
			case nil:
				// Null keys do not match an equality join.
			default:
				delete(values, id)
			}
		}
	}
	counts := make(map[int64]int64, len(values))
	for id, distinct := range values {
		counts[id] = int64(len(distinct))
	}
	return counts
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
		avoidedBytes := float64(s.Bytes) * (1 - coverage)
		if coverage >= .9 && avoidedBytes < buildRows*bytesPerBuildRow {
			return "low estimated benefit"
		}
	}
	return ""
}
