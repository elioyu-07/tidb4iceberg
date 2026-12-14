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
	"fmt"
	"io"
	"iter"
	"net/url"
	"os"
	"path"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	icebergio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/io/gocloud/blobfs"
	"github.com/apache/iceberg-go/table"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/pingcap/tidb/pkg/config"
	"gocloud.dev/blob/s3blob"
)

// ScanSource holds one immutable Catalog response for a table in a statement.
type ScanSource struct {
	Table        *table.Table
	Config       config.IcebergCatalog
	PrivilegeKey string
	snapshotID   int64
}

// AtVersion selects a snapshot from the same Catalog response as the live scan.
func (s ScanSource) AtVersion(version string) (*ScanSource, error) {
	id, err := strconv.ParseInt(version, 10, 64)
	if err != nil || id <= 0 {
		return nil, errors.New("Iceberg version must be a positive 64-bit snapshot ID")
	}
	if s.Table.SnapshotByID(id) == nil {
		return nil, fmt.Errorf("Iceberg snapshot %d does not exist", id)
	}
	s.snapshotID = id
	return &s, nil
}

// IdentityPartitionedBy reports whether all partition specs can prune by this field.
func (s *ScanSource) IdentityPartitionedBy(fieldID int64) bool {
	specs := s.Table.Metadata().PartitionSpecs()
	for _, spec := range specs {
		found := false
		for _, field := range spec.Fields() {
			if _, identity := field.Transform.(iceberg.IdentityTransform); identity &&
				len(field.SourceIDs) == 1 && int64(field.SourceIDs[0]) == fieldID {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return len(specs) != 0
}

// Snapshots lists retained snapshots in newest-first order without reading data files.
func (s *ScanSource) Snapshots() []table.Snapshot {
	snapshots := s.Table.Metadata().Snapshots()
	slices.SortFunc(snapshots, func(a, b table.Snapshot) int {
		if order := cmp.Compare(b.TimestampMs, a.TimestampMs); order != 0 {
			return order
		}
		return cmp.Compare(b.SnapshotID, a.SnapshotID)
	})
	return snapshots
}

// Open plans a scan of the snapshot in the pinned Catalog response.
func (s *ScanSource) Open(ctx context.Context, fields []string, filter iceberg.BooleanExpression, batchSize int, stats *ScanStats) (
	*arrow.Schema, iter.Seq2[arrow.RecordBatch, error], func() error, error,
) {
	if stats != nil {
		stats.started = time.Now()
		ctx = compute.WithAllocator(ctx, &scanAllocator{stats: stats})
	}
	fsys, closer, err := openDataRoot(ctx, s.Config)
	if err == nil {
		fsys.stats = stats
	}
	if err != nil {
		return nil, nil, nil, err
	}
	// Use only operator-configured I/O. REST table properties can carry credentials or endpoint overrides.
	pinned := table.New(s.Table.Identifier(), s.Table.Metadata(), s.Table.MetadataLocation(),
		func(context.Context) (icebergio.IO, error) { return fsys, nil }, nil)
	scan := pinned.Scan(table.WithSelectedFields(fields...), table.WithRowFilter(filter),
		table.WithMaxConcurrency(2), table.WithArrowBatchSize(batchSize), table.WithSnapshotID(s.snapshotID))
	closeScan := func() error { return errors.Join(scan.Close(), closer.Close()) }
	tasks, err := scan.PlanFiles(ctx)
	if err != nil {
		_ = closeScan()
		return nil, nil, nil, scanError(ctx, "plan", err)
	}
	if stats != nil {
		stats.PlannedFiles = len(tasks)
	}
	for _, task := range tasks {
		if err := validateTask(task); err != nil {
			_ = closeScan()
			return nil, nil, nil, err
		}
	}
	schema, records, err := scan.ReadTasks(ctx, tasks)
	if err != nil {
		_ = closeScan()
		return nil, nil, nil, scanError(ctx, "open", err)
	}
	return schema, func(yield func(arrow.RecordBatch, error) bool) {
		for record, err := range records {
			if err != nil {
				yield(nil, scanError(ctx, "read", err))
				return
			}
			if !yield(record, nil) {
				return
			}
		}
	}, closeScan, nil
}

func validateTask(task table.FileScanTask) error {
	if task.File.FileFormat() != iceberg.ParquetFile || len(task.DeletionVectorFiles) > 0 {
		return errors.New("Iceberg scan supports Parquet data and v2 row deletes")
	}
	for _, files := range [][]iceberg.DataFile{task.DeleteFiles, task.EqualityDeleteFiles} {
		for _, file := range files {
			if file.FileFormat() != iceberg.ParquetFile {
				return errors.New("Iceberg scan supports Parquet delete files")
			}
		}
	}
	return nil
}

func scanError(ctx context.Context, operation string, cause error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if errors.Is(cause, errIcebergPath) {
		return errIcebergPath
	}
	// Storage errors may include signed URLs or other authentication details.
	return fmt.Errorf("Iceberg scan could not %s files", operation)
}

var errIcebergPath = errors.New("Iceberg file is outside the configured data-root")

type rootedIcebergIO struct {
	root  *url.URL
	open  func(string) (icebergio.File, error)
	stats *ScanStats
}

func openDataRoot(ctx context.Context, cfg config.IcebergCatalog) (*rootedIcebergIO, io.Closer, error) {
	root, err := cfg.DataRootURL()
	if err != nil {
		return nil, nil, err
	}
	if root.Scheme == "file" {
		dir, err := os.OpenRoot(root.Path)
		if err != nil {
			return nil, nil, scanError(ctx, "open data-root for", err)
		}
		fsys := &rootedIcebergIO{root: root, open: func(location string) (icebergio.File, error) {
			return dir.Open(strings.TrimPrefix(location, root.Path+"/"))
		}}
		return fsys, dir, nil
	}
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx)
	if err != nil {
		return nil, nil, scanError(ctx, "configure S3 for", err)
	}
	bucket, err := s3blob.OpenBucketV2(ctx, s3.NewFromConfig(awsCfg), root.Host, nil)
	if err != nil {
		return nil, nil, scanError(ctx, "open S3 for", err)
	}
	blob := blobfs.New(ctx, bucket, blobfs.DefaultObjectLocationExtractor(root.Host, "s3"))
	return &rootedIcebergIO{root: root, open: blob.Open}, bucket, nil
}

func locationInDataRoot(root *url.URL, location string) (*url.URL, error) {
	u, err := url.Parse(location)
	if err != nil || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" ||
		(u.Scheme != root.Scheme && !(u.Scheme == "" && root.Scheme == "file")) ||
		u.Host != root.Host || path.Clean(u.Path) != u.Path || !strings.HasPrefix(u.Path, root.Path+"/") {
		return nil, errIcebergPath
	}
	// S3 FileIO extracts the object key from the original URI.
	if root.Scheme == "s3" && !strings.HasPrefix(u.EscapedPath(), root.EscapedPath()+"/") {
		return nil, errIcebergPath
	}
	return u, nil
}

func (fsys *rootedIcebergIO) Open(location string) (icebergio.File, error) {
	u, err := locationInDataRoot(fsys.root, location)
	if err != nil {
		return nil, err
	}
	if fsys.root.Scheme == "file" {
		location = u.Path
	}
	if fsys.stats == nil {
		return fsys.open(location)
	}
	fsys.stats.firstIO.CompareAndSwap(0, time.Since(fsys.stats.started).Nanoseconds()+1)
	file, err := fsys.open(location)
	if err != nil {
		return nil, err
	}
	fsys.stats.opens.Add(1)
	return &observedIcebergFile{File: file, stats: fsys.stats}, nil
}

func (*rootedIcebergIO) Remove(string) error { return errors.New("Iceberg data-root is read-only") }

// ScanStats collects I/O and Arrow allocation data for EXPLAIN ANALYZE.
type ScanStats struct {
	PlannedFiles int

	started       time.Time
	firstIO       atomic.Int64
	opens         atomic.Int64
	bytesRead     atomic.Int64
	allocated     atomic.Int64
	peakAllocated atomic.Int64
}

// Snapshot returns metrics collected once an executor closes the scan.
func (s *ScanStats) Snapshot() (firstIO time.Duration, opens, bytesRead, peakArrow int64) {
	return time.Duration(max(s.firstIO.Load()-1, 0)), s.opens.Load(), s.bytesRead.Load(), s.peakAllocated.Load()
}

type observedIcebergFile struct {
	icebergio.File
	stats *ScanStats
}

func (f *observedIcebergFile) Read(p []byte) (int, error) {
	n, err := f.File.Read(p)
	f.stats.bytesRead.Add(int64(n))
	return n, err
}

func (f *observedIcebergFile) ReadAt(p []byte, offset int64) (int, error) {
	n, err := f.File.ReadAt(p, offset)
	f.stats.bytesRead.Add(int64(n))
	return n, err
}

type scanAllocator struct {
	stats *ScanStats
}

func (a *scanAllocator) Allocate(size int) []byte {
	buf := memory.DefaultAllocator.Allocate(size)
	a.track(len(buf))
	return buf
}

func (a *scanAllocator) Reallocate(size int, old []byte) []byte {
	buf := memory.DefaultAllocator.Reallocate(size, old)
	a.track(len(buf) - len(old))
	return buf
}

func (a *scanAllocator) Free(buf []byte) {
	memory.DefaultAllocator.Free(buf)
	a.stats.allocated.Add(-int64(len(buf)))
}

func (a *scanAllocator) track(change int) {
	current := a.stats.allocated.Add(int64(change))
	for peak := a.stats.peakAllocated.Load(); current > peak; peak = a.stats.peakAllocated.Load() {
		if a.stats.peakAllocated.CompareAndSwap(peak, current) {
			break
		}
	}
}
