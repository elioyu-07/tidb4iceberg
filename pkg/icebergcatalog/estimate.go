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

// ScanEstimate describes candidate data files before applying row deletes or the
// remaining SQL filters. Negative byte or file counts indicate unknown totals.
type ScanEstimate struct {
	Rows, Bytes, Files int64
	FromFiles          bool
}

// Estimate uses the selected snapshot summary, refining it with bounded manifest
// planning for eligible filters. It never reads Parquet files or blocks query
// execution on a failed estimate.
func (s *ScanSource) Estimate(ctx context.Context, filter iceberg.BooleanExpression) *ScanEstimate {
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
	}
	deleteFiles := props.GetInt64("total-delete-files", 0)
	if filter != nil && summary.Files >= 0 && deleteFiles >= 0 && summary.Files <= maxEstimateFiles-deleteFiles {
		if selected := s.estimateFiles(ctx, filter); selected != nil {
			return selected
		}
	}
	if summary.Rows < 0 {
		return nil
	}
	return summary
}

func (s *ScanSource) estimateFiles(ctx context.Context, filter iceberg.BooleanExpression) *ScanEstimate {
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
	estimate := &ScanEstimate{Files: int64(len(tasks)), FromFiles: true}
	for _, task := range tasks {
		estimate.Rows += task.File.Count()
		estimate.Bytes += task.File.FileSizeBytes()
	}
	return estimate
}
