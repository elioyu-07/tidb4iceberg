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
	"math"
	"net/url"
	"os"
	"path"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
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
	"golang.org/x/sync/semaphore"
)

const (
	maxPrefetchDataBytes      = 64 << 20
	maxIcebergReaderAllowance = 8
)

var (
	icebergFileReaders  scanReaderBudget
	icebergS3Operations = semaphore.NewWeighted(32)
)

type scanReaderBudget struct {
	mu     sync.Mutex
	active int
}

// reserve gives a scan at least one reader so an already opened sibling cannot
// prevent it from progressing. All readers count against the allowance for
// additional prefetch on this node.
func (b *scanReaderBudget) reserve(requested, allowance int) (int, func()) {
	b.mu.Lock()
	workers := max(1, min(requested, allowance-b.active))
	b.active += workers
	b.mu.Unlock()
	return workers, sync.OnceFunc(func() {
		b.mu.Lock()
		b.active -= workers
		b.mu.Unlock()
	})
}

// ScanSource holds one immutable Catalog response for a table in a statement.
type ScanSource struct {
	Table        *table.Table
	Config       config.IcebergCatalog
	PrivilegeKey string
	snapshotID   int64
}

// AtVersion pins a snapshot ID or a quoted tag from the statement's Catalog response.
func (s ScanSource) AtVersion(version string, quoted bool) (*ScanSource, error) {
	id, err := strconv.ParseInt(version, 10, 64)
	// Preserve numeric strings as IDs, including the error for overflow.
	if err == nil || !quoted || errors.Is(err, strconv.ErrRange) {
		if err != nil || id <= 0 {
			return nil, errors.New("Iceberg version must be a positive 64-bit snapshot ID")
		}
		if s.Table.SnapshotByID(id) == nil {
			return nil, fmt.Errorf("Iceberg snapshot %d does not exist", id)
		}
		s.snapshotID = id
		return &s, nil
	}
	for name, ref := range s.Table.Metadata().Refs() {
		if name != version {
			continue
		}
		if ref.SnapshotRefType != table.TagRef {
			return nil, fmt.Errorf("Iceberg reference %q is not a tag", version)
		}
		if s.Table.SnapshotByID(ref.SnapshotID) == nil {
			return nil, fmt.Errorf("Iceberg tag %q refers to an unavailable snapshot", version)
		}
		s.snapshotID = ref.SnapshotID
		return &s, nil
	}
	return nil, fmt.Errorf("Iceberg tag %q does not exist", version)
}

// AtTimestamp pins the version that was current at the requested instant.
func (s ScanSource) AtTimestamp(value string, location *time.Location) (*ScanSource, error) {
	at, err := parseIcebergTimestamp(value, location)
	if err != nil {
		return nil, err
	}

	// Match Iceberg's Java reference implementation and use the last eligible
	// history entry. A rollback can make an older snapshot current again, and
	// several changes can share the same millisecond.
	var id int64
	millis := at.UnixMilli()
	for entry := range s.Table.Metadata().SnapshotLogs() {
		if entry.TimestampMs <= millis {
			id = entry.SnapshotID
		}
	}
	if id == 0 || s.Table.SnapshotByID(id) == nil {
		return nil, fmt.Errorf("no retained Iceberg snapshot at or before timestamp %q", value)
	}
	s.snapshotID = id
	return &s, nil
}

func parseIcebergTimestamp(value string, location *time.Location) (time.Time, error) {
	if at, err := time.Parse(time.RFC3339Nano, value); err == nil {
		return at, nil
	}
	wall, err := time.Parse(time.DateTime, value)
	if err != nil {
		return time.Time{}, fmt.Errorf("invalid Iceberg timestamp %q: use YYYY-MM-DD HH:MM:SS[.fraction] or RFC3339 with an offset", value)
	}
	year, month, day := wall.Date()
	hour, minute, second := wall.Clock()
	at := time.Date(year, month, day, hour, minute, second, wall.Nanosecond(), location)
	if at.Format(time.DateTime) != wall.Format(time.DateTime) {
		return time.Time{}, fmt.Errorf("invalid Iceberg timestamp %q in time zone %s", value, location)
	}
	return at, nil
}

// Snapshot returns the version pinned for this scan, or nil for an empty table.
func (s *ScanSource) Snapshot() *table.Snapshot {
	if s.snapshotID != 0 {
		return s.Table.SnapshotByID(s.snapshotID)
	}
	return s.Table.CurrentSnapshot()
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

// OpenedScan holds an exact metadata count or a stream of Arrow records.
type OpenedScan struct {
	Schema        *arrow.Schema
	Records       iter.Seq2[arrow.RecordBatch, error]
	Close         func() error
	MetadataCount *int64
}

// Open plans a scan of the snapshot in the pinned Catalog response. A metadata
// count may be returned if all selected data is covered by the filter and no
// delete files apply. Otherwise the same planned tasks are read as usual.
func (s *ScanSource) Open(ctx context.Context, fields []string, filter iceberg.BooleanExpression,
	batchSize int, stats *ScanStats, tryMetadataCount bool,
) (*OpenedScan, error) {
	if stats != nil {
		stats.started = time.Now()
		ctx = compute.WithAllocator(ctx, &scanAllocator{stats: stats})
	}
	fsys, closer, err := openDataRoot(ctx, s.Config)
	if err == nil {
		fsys.stats = stats
	}
	if err != nil {
		return nil, err
	}
	pinned := s.pinnedTable(fsys)
	scanOptions := []table.ScanOption{table.WithSelectedFields(fields...), table.WithRowFilter(filter),
		table.WithArrowBatchSize(batchSize), table.WithSnapshotID(s.snapshotID)}
	scan := pinned.Scan(append(scanOptions, table.WithMaxConcurrency(2))...)
	workers := 1
	var releaseReaders func()
	closeScan := sync.OnceValue(func() error {
		if releaseReaders != nil {
			defer releaseReaders()
		}
		return errors.Join(scan.Close(), closer.Close())
	})
	planningStart := time.Now()
	tasks, err := scan.PlanFiles(ctx)
	if err != nil {
		_ = closeScan()
		return nil, scanError(ctx, "plan", err)
	}
	if stats != nil {
		stats.PlanTime = time.Since(planningStart)
		stats.PlannedFiles = len(tasks)
		for _, task := range tasks {
			stats.PlannedDataBytes += task.File.FileSizeBytes()
		}
	}
	if tryMetadataCount {
		if count, exact := countIcebergTasks(tasks, filter != nil); exact {
			return &OpenedScan{MetadataCount: &count, Close: closeScan}, nil
		}
	}
	var largestFile int64
	for _, task := range tasks {
		if err := validateTask(task); err != nil {
			_ = closeScan()
			return nil, err
		}
		workingBytes := task.File.FileSizeBytes()
		for _, file := range task.DeleteFiles {
			workingBytes += file.FileSizeBytes()
		}
		for _, file := range task.EqualityDeleteFiles {
			workingBytes += file.FileSizeBytes()
		}
		largestFile = max(largestFile, workingBytes)
	}
	// The Iceberg reader can hold complete decoded files while returning batches
	// in order. Limit prefetch using the largest data file and its delete files.
	concurrency := min(config.GetGlobalConfig().Iceberg.IcebergReadConcurrency(), len(tasks),
		int(maxPrefetchDataBytes/max(largestFile, 1)))
	if len(tasks) != 0 {
		workers, releaseReaders = icebergFileReaders.reserve(concurrency, min(maxIcebergReaderAllowance, runtime.GOMAXPROCS(0)))
	}
	if workers != 2 {
		_ = scan.Close()
		scan = pinned.Scan(append(scanOptions, table.WithMaxConcurrency(workers))...)
	}
	if stats != nil {
		stats.ReadConcurrency = workers
		if len(tasks) == 0 {
			stats.ReadConcurrency = 0
		}
	}
	schema, records, err := scan.ReadTasks(ctx, tasks)
	if err != nil {
		_ = closeScan()
		return nil, scanError(ctx, "open", err)
	}
	return &OpenedScan{Schema: schema, Close: closeScan, Records: func(yield func(arrow.RecordBatch, error) bool) {
		if releaseReaders != nil {
			defer releaseReaders()
		}
		for record, err := range records {
			if err != nil {
				yield(nil, scanError(ctx, "read", err))
				return
			}
			if !yield(record, nil) {
				return
			}
		}
	}}, nil
}

// countIcebergTasks only trusts whole-file record counts. The local planner
// may split a Parquet file into byte ranges; its first range always starts at
// zero. Each range carries the same file-level row count and residual.
func countIcebergTasks(tasks []table.FileScanTask, hasFilter bool) (int64, bool) {
	var count int64
	for _, task := range tasks {
		if task.File.FileFormat() != iceberg.ParquetFile ||
			len(task.DeleteFiles)+len(task.EqualityDeleteFiles)+len(task.DeletionVectorFiles) != 0 {
			return 0, false
		}
		if hasFilter {
			if _, coversFile := task.Residual.(iceberg.AlwaysTrue); !coversFile {
				return 0, false
			}
		}
		if task.Start == 0 {
			rows := task.File.Count()
			if rows < 0 || rows > math.MaxInt64-count {
				return 0, false
			}
			count += rows
		}
	}
	return count, true
}

// Use only operator-configured I/O. REST table properties can carry credentials or endpoint overrides.
func (s *ScanSource) pinnedTable(fsys *rootedIcebergIO) *table.Table {
	return table.New(s.Table.Identifier(), s.Table.Metadata(), s.Table.MetadataLocation(),
		func(context.Context) (icebergio.IO, error) { return fsys, nil }, nil)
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
	root              *url.URL
	s3Context         context.Context
	open              func(string) (icebergio.File, error)
	stats             *ScanStats
	estimateRemaining *atomic.Int64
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
	return &rootedIcebergIO{root: root, open: blob.Open, s3Context: ctx}, bucket, nil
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
	if fsys.s3Context != nil {
		if err := icebergS3Operations.Acquire(fsys.s3Context, 1); err != nil {
			return nil, err
		}
		defer icebergS3Operations.Release(1)
	}
	if remaining := fsys.estimateRemaining; remaining != nil {
		if remaining.Load() < estimateMinFileCharge {
			return nil, errEstimateBudget
		}
		file, err := fsys.open(location)
		if err != nil {
			return nil, err
		}
		info, err := file.Stat()
		if err != nil {
			_ = file.Close()
			return nil, err
		}
		if remaining.Add(-max(info.Size(), estimateMinFileCharge)) < 0 {
			_ = file.Close()
			return nil, errEstimateBudget
		}
		if fsys.s3Context != nil {
			return &icebergScanFile{File: file, s3Context: fsys.s3Context}, nil
		}
		return file, nil
	}
	if fsys.stats != nil {
		fsys.stats.firstIO.CompareAndSwap(0, time.Since(fsys.stats.started).Nanoseconds()+1)
	}
	file, err := fsys.open(location)
	if err != nil {
		return nil, err
	}
	if fsys.stats != nil {
		fsys.stats.opens.Add(1)
	}
	if fsys.stats == nil && fsys.s3Context == nil {
		return file, nil
	}
	return &icebergScanFile{File: file, stats: fsys.stats, s3Context: fsys.s3Context}, nil
}

func (*rootedIcebergIO) Remove(string) error { return errors.New("Iceberg data-root is read-only") }

// ScanStats collects I/O and Arrow allocation data for EXPLAIN ANALYZE.
type ScanStats struct {
	PlannedFiles     int
	PlannedDataBytes int64
	PlanTime         time.Duration
	ReadConcurrency  int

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

// ArrowBytes returns the current allocation tracked by the Arrow scan allocator.
func (s *ScanStats) ArrowBytes() int64 { return s.allocated.Load() }

type icebergScanFile struct {
	icebergio.File
	stats     *ScanStats
	s3Context context.Context
}

func (f *icebergScanFile) Read(p []byte) (int, error) {
	if f.s3Context != nil {
		if err := icebergS3Operations.Acquire(f.s3Context, 1); err != nil {
			return 0, err
		}
		defer icebergS3Operations.Release(1)
	}
	n, err := f.File.Read(p)
	if f.stats != nil {
		f.stats.bytesRead.Add(int64(n))
	}
	return n, err
}

func (f *icebergScanFile) ReadAt(p []byte, offset int64) (int, error) {
	if f.s3Context != nil {
		if err := icebergS3Operations.Acquire(f.s3Context, 1); err != nil {
			return 0, err
		}
		defer icebergS3Operations.Release(1)
	}
	n, err := f.File.ReadAt(p, offset)
	if f.stats != nil {
		f.stats.bytesRead.Add(int64(n))
	}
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
