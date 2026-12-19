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
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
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
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/iceberg-go"
	icebergio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/io/gocloud/blobfs"
	"github.com/apache/iceberg-go/table"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/externaltable/scanapi"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/types"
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
	Schema            *arrow.Schema
	Records           iter.Seq2[arrow.RecordBatch, error]
	Close             func() error
	MetadataCount     *int64
	MetadataAggregate *types.Datum
}

// plannedScan owns the immutable source, static filter, planned work and its
// I/O session. Runtime pruning can discard whole tasks, never recreate them
// or detach their delete-file associations.
type plannedScan struct {
	ctx            context.Context
	cancel         context.CancelCauseFunc
	fsys           *rootedIcebergIO
	pinned         *table.Table
	scan           *table.Scan
	options        []table.ScanOption
	planOnlyFilter bool
	taskRowFilter  bool
	lateRead       *lateStringRead
	closer         io.Closer
	tasks          []table.FileScanTask
	batchSize      int
	planningTime   time.Duration
}

func (s *ScanSource) plan(ctx context.Context, fields []string, filter, earlyFilter iceberg.BooleanExpression, batchSize int, stats *ScanStats) (*plannedScan, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	if stats != nil {
		stats.started = time.Now()
		ctx = compute.WithAllocator(ctx, &scanAllocator{stats: stats})
	}
	fsys, closer, err := openDataRoot(ctx, s.Config)
	if err != nil {
		cancel(err)
		return nil, err
	}
	fsys.stats = stats
	if fsys.endpointScope != "" {
		fsys.cacheScope = identityDigest([]string{s.PrivilegeKey, s.Config.PrivilegeDB, s.Config.CatalogName, s.Config.URI, s.Config.DataRoot}, 32)
	}
	if snap := s.Snapshot(); snap != nil {
		fsys.manifestList = snap.ManifestList
	}
	pinned := s.pinnedTable(fsys)
	options := []table.ScanOption{table.WithSelectedFields(fields...), table.WithRowFilter(filter),
		table.WithArrowBatchSize(batchSize), table.WithSnapshotID(s.snapshotID), table.WithScanPlanningMode(table.ScanPlanningLocal)}
	planningOptions := append(slices.Clone(options), table.WithMaxConcurrency(2))
	if earlyFilter != nil {
		if filter != nil {
			earlyFilter = iceberg.NewAnd(filter, earlyFilter)
		}
		planningOptions = append(planningOptions, table.WithRowFilter(earlyFilter))
	}
	scan := pinned.Scan(planningOptions...)
	started := time.Now()
	tasks, err := scan.PlanFiles(ctx)
	fsys.readPhase.Store(true)
	if err != nil {
		_ = scan.Close()
		_ = closer.Close()
		scanErr := scanError(ctx, "plan", err)
		cancel(err)
		return nil, scanErr
	}
	return &plannedScan{ctx: ctx, cancel: cancel, fsys: fsys, pinned: pinned, scan: scan, options: options, planOnlyFilter: earlyFilter != nil, closer: closer, tasks: tasks, batchSize: batchSize, planningTime: time.Since(started)}, nil
}

// Open plans static filters once, then opens only the retained tasks.
func (s *ScanSource) Open(ctx context.Context, fields []string, filter iceberg.BooleanExpression,
	batchSize int, stats *ScanStats, tryMetadataCount bool,
) (*OpenedScan, error) {
	return s.OpenWithRuntimeFilter(ctx, fields, filter, batchSize, stats, tryMetadataCount, nil, nil)
}

// OpenWithRuntimeFilter applies a completed runtime filter before opening data.
// Keep task residuals intact; the SQL join remains authoritative.
func (s *ScanSource) OpenWithRuntimeFilter(ctx context.Context, fields []string, filter iceberg.BooleanExpression,
	batchSize int, stats *ScanStats, tryMetadataCount bool, metadataAggregate *scanapi.MetadataAggregate, runtimeFilter *RuntimePartitionFilter,
) (*OpenedScan, error) {
	earlyFilter := s.identityRuntimePlanningFilter(runtimeFilter)
	p, err := s.plan(ctx, fields, filter, earlyFilter, batchSize, stats)
	if err != nil {
		return nil, err
	}
	if earlyFilter != nil {
		if stats != nil {
			stats.RuntimePlanning = true
			stats.RuntimePartitions = s.countIdentityRuntimePartitions(p.tasks, runtimeFilter.FieldID)
		}
	} else if runtimeFilter != nil {
		if typ := s.MetricsIntegerField(runtimeFilter.FieldID); typ != nil {
			p.tasks = pruneIntegerMetricTasks(ctx, p.tasks, runtimeFilter.FieldID, typ, runtimeFilter.Keys, stats)
			if s.applyRuntimeTaskFilter(p, filter, runtimeFilter) && stats != nil {
				stats.RuntimeRowGroups = true
				// A file-level fallback does not prevent useful pruning at
				// the row-group level: report both the stage and file reason.
			}
		} else {
			p.tasks = s.pruneRuntimeTasks(ctx, p.tasks, runtimeFilter, stats)
		}
	}
	if err := ctx.Err(); err != nil {
		p.cancel(err)
		_ = p.scan.Close()
		_ = p.closer.Close()
		return nil, err
	}
	if runtimeFilter == nil && filter != nil && batchSize > 0 {
		p.lateRead = planLateStringRead(p.scan, filter, p.tasks, batchSize)
	}
	return p.read(stats, tryMetadataCount, metadataAggregate, filter != nil)
}

// applyRuntimeTaskFilter uses iceberg-go's task residual interface, which
// passes the expression to its Parquet stats evaluator and row evaluator.
// Keeping its own cursor for original positions preserves v2 position deletes.
func (s *ScanSource) applyRuntimeTaskFilter(plan *plannedScan, static iceberg.BooleanExpression, filter *RuntimePartitionFilter) bool {
	if len(filter.Keys) == 0 || len(filter.Keys) > 32 || len(plan.tasks) == 0 {
		return false
	}
	schema, err := s.Table.Scan(table.WithSnapshotID(s.snapshotID)).Projection()
	if err != nil {
		return false
	}
	field, ok := schema.FindFieldByID(filter.FieldID)
	if !ok {
		return false
	}
	dynamic := iceberg.SetPredicate(iceberg.OpIn, iceberg.Reference(field.Name), filter.Keys)
	// Use the original static expression rather than combining already-bound
	// task residuals with an unbound new predicate. The original predicate is
	// always equivalent to its partition-simplified form on matching files.
	if static != nil {
		dynamic = iceberg.NewAnd(static, dynamic)
	}
	tasks := slices.Clone(plan.tasks)
	for i := range tasks {
		tasks[i].Residual = dynamic
	}
	plan.tasks = tasks
	plan.taskRowFilter = true
	return true
}

func (p *plannedScan) read(stats *ScanStats, tryMetadataCount bool, metadataAggregate *scanapi.MetadataAggregate, hasStaticFilter bool) (*OpenedScan, error) {
	tasks := p.tasks
	scan := p.scan
	workers := 1
	var releaseReaders func()
	closeScan := sync.OnceValue(func() error {
		p.cancel(nil)
		if releaseReaders != nil {
			defer releaseReaders()
		}
		return errors.Join(scan.Close(), p.closer.Close())
	})
	if stats != nil {
		stats.PlanTime = p.planningTime
		stats.PlannedFiles = len(tasks)
		estimate := summarizeIcebergTasks(tasks)
		stats.PlannedDataBytes = estimate.Bytes
		stats.PlannedUniqueDataFiles = estimate.Files
		stats.PlannedScanBytes = estimate.ScanBytes
	}
	if tryMetadataCount && !p.taskRowFilter {
		if count, exact := countIcebergTasks(tasks, hasStaticFilter); exact {
			return &OpenedScan{MetadataCount: &count, Close: closeScan}, nil
		}
	}
	if metadataAggregate != nil && !p.taskRowFilter && !hasStaticFilter {
		if value, exact := aggregateIcebergTasks(tasks, p.pinned.Schema(), *metadataAggregate); exact {
			return &OpenedScan{MetadataAggregate: &value, Close: closeScan}, nil
		}
	}
	var largestFile int64
	for _, task := range tasks {
		if err := validateTask(task); err != nil {
			_ = closeScan()
			return nil, err
		}
		largestFile = max(largestFile, scanTaskFileBytes(task))
	}
	// The SDK's ordered queue can otherwise retain a whole task per reader.
	limits := config.GetGlobalConfig().Iceberg
	allowance := min(maxIcebergReaderAllowance, runtime.GOMAXPROCS(0))
	readerLimit := limits.IcebergReadConcurrency()
	if limits.AdaptivePrefetch && limits.ReadConcurrency == 0 {
		// Only an unset limit permits automatic sizing. The existing per-scan
		// byte cap and node admission still decide the effective concurrency.
		target := automaticReadTarget(tasks, hasWideProjection(scan), readerLimit, allowance)
		if target > readerLimit && stats != nil {
			stats.AutoReadTarget = target
		}
		readerLimit = target
	}
	requested := min(readerLimit, len(tasks), allowance)
	legacy := min(requested, int(maxPrefetchDataBytes/max(largestFile, 1)))
	var buffers []int
	weights := adaptivePrefetchWeights(tasks, max(1, legacy), requested, limits.AdaptivePrefetch)
	if weights == nil && limits.AdaptivePrefetch && requested > 1 {
		weights = redistributableTaskWeights(tasks)
		buffers = taskRecordBuffers(tasks, p.batchSize)
	}
	var lease *scanReaderLease
	switch {
	case weights != nil:
		// Each adaptive stream reads exactly one task. Reserve process slots
		// when tasks start, not for the lifetime of the scan.
		workers = 1
		lease = icebergFileReaders.lease(requested, allowance)
		lease.setDemand(0)
		releaseReaders = lease.close
	case len(tasks) != 0:
		workers, releaseReaders = icebergFileReaders.reserve(legacy, allowance)
	}
	// The reader consumes existing tasks and their residuals. Only the
	// planner is given the additional manifest pruning predicate.
	if workers != 2 || p.planOnlyFilter {
		_ = scan.Close()
		scan = p.pinned.Scan(append(p.options, table.WithMaxConcurrency(workers))...)
	}
	if stats != nil && len(tasks) != 0 && weights == nil {
		stats.ReadConcurrency = workers
	}
	if stats != nil || p.fsys.readObjectRange != nil {
		// Classify against the tasks, not the path suffix: deletes are also Parquet.
		p.fsys.dataPaths = make(map[string]int64, len(tasks))
		if p.fsys.readObjectRange != nil {
			p.fsys.deletePaths = make(map[string]struct{})
		}
		for _, task := range tasks {
			location := task.File.FilePath()
			if p.fsys.root.Scheme == "file" {
				u, err := locationInDataRoot(p.fsys.root, location)
				if err != nil {
					continue
				}
				location = u.Path
			}
			p.fsys.dataPaths[location] = task.File.FileSizeBytes()
			if p.fsys.deletePaths != nil {
				for _, files := range [][]iceberg.DataFile{task.DeleteFiles, task.EqualityDeleteFiles} {
					for _, file := range files {
						p.fsys.deletePaths[file.FilePath()] = struct{}{}
					}
				}
			}
		}
	}
	var schema *arrow.Schema
	var records iter.Seq2[arrow.RecordBatch, error]
	var err error
	// Reader admission and per-file open strategy are independent. A lease
	// controls only the window; it must not bypass late text-page reads.
	if weights == nil && p.lateRead == nil {
		schema, records, err = scan.ReadTasks(p.ctx, tasks)
	} else {
		schema, _, err = scan.ReadTasks(p.ctx, nil)
		reserve := func(bool) func() { return func() {} }
		window := workers
		var demand []func(int)
		if weights == nil {
			// Non-adaptive late reads already own their ordinary reader slots.
			weights = make([]int64, len(tasks))
			for i, task := range tasks {
				weights[i] = min(maxPrefetchDataBytes, scanTaskFileBytes(task))
			}
			buffers = nil
		} else {
			window = requested
			reserve = lease.reserve
			demand = []func(int){lease.setDemand}
			if stats != nil {
				stats.AdaptivePrefetch = true
			}
		}
		records = prefetchedRecords(p.ctx, p.cancel, weights, buffers, window, reserve,
			func(i int) (iter.Seq2[arrow.RecordBatch, error], error) {
				if p.lateRead != nil {
					return p.lateRead.open(p.ctx, p.fsys, scan, schema, tasks[i:i+1])
				}
				_, stream, err := scan.ReadTasks(p.ctx, tasks[i:i+1])
				return stream, err
			}, stats, demand...)
	}

	if err != nil {
		scanErr := scanError(p.ctx, "open", err)
		_ = closeScan()
		return nil, scanErr
	}
	return &OpenedScan{Schema: schema, Close: closeScan, Records: func(yield func(arrow.RecordBatch, error) bool) {
		if releaseReaders != nil {
			defer releaseReaders()
		}
		for record, err := range records {
			if err != nil {
				// A sibling task failure also cancels object reads. Keep
				// that original error rather than masking it as cancellation.
				ctx := p.ctx
				if weights != nil && !errors.Is(err, ctx.Err()) {
					ctx = context.WithoutCancel(ctx)
				}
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

// aggregateIcebergTasks answers integer MIN/MAX from complete Parquet file
// metrics. It deliberately requires every participating row to be non-null
// and declines delete files, unknown bounds, split ranges, and duplicate files.
func aggregateIcebergTasks(tasks []table.FileScanTask, schema *iceberg.Schema, aggregate scanapi.MetadataAggregate) (types.Datum, bool) {
	if aggregate.Function != ast.AggFuncCount && aggregate.Function != ast.AggFuncMin && aggregate.Function != ast.AggFuncMax {
		return types.Datum{}, false
	}
	field, ok := schema.FindFieldByID(int(aggregate.FieldID))
	if !ok || aggregate.Function != ast.AggFuncCount && field.Type != (iceberg.Int32Type{}) && field.Type != (iceberg.Int64Type{}) {
		return types.Datum{}, false
	}
	seen := make(map[string]struct{}, len(tasks))
	var value int64
	found := false
	var count int64
	for _, task := range tasks {
		if task.Start != 0 || task.File.FileFormat() != iceberg.ParquetFile ||
			len(task.DeleteFiles)+len(task.EqualityDeleteFiles)+len(task.DeletionVectorFiles) != 0 {
			return types.Datum{}, false
		}
		path := task.File.FilePath()
		if _, duplicate := seen[path]; duplicate {
			continue
		}
		seen[path] = struct{}{}
		rows := task.File.Count()
		if rows < 0 {
			return types.Datum{}, false
		}
		if rows == 0 {
			continue
		}
		nulls, known := task.File.NullValueCounts()[int(aggregate.FieldID)]
		if !known || nulls != 0 {
			return types.Datum{}, false
		}
		if aggregate.Function == ast.AggFuncCount {
			if rows > math.MaxInt64-count {
				return types.Datum{}, false
			}
			count += rows
			continue
		}
		bounds := task.File.LowerBoundValues()
		if aggregate.Function == ast.AggFuncMax {
			bounds = task.File.UpperBoundValues()
		}
		bound, known := bounds[int(aggregate.FieldID)]
		current, valid := estimateIntegerBound(field.Type, bound)
		if !known || !valid {
			return types.Datum{}, false
		}
		if !found || (aggregate.Function == ast.AggFuncMin && current < value) || (aggregate.Function == ast.AggFuncMax && current > value) {
			value, found = current, true
		}
	}
	if aggregate.Function == ast.AggFuncCount {
		return types.NewIntDatum(count), true
	}
	if !found {
		return types.NewDatum(nil), true
	}
	return types.NewIntDatum(value), true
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
	if errors.Is(cause, errIcebergObjectChanged) {
		return errIcebergObjectChanged
	}
	if errors.Is(cause, errIcebergObjectIdentity) {
		return errIcebergObjectIdentity
	}
	// Storage errors may include signed URLs or other authentication details.
	return fmt.Errorf("Iceberg scan could not %s files", operation)
}

var errIcebergPath = errors.New("Iceberg file is outside the configured data-root")

type rootedIcebergIO struct {
	credentials       aws.CredentialsProvider
	root              *url.URL
	s3Context         context.Context
	open              func(string) (icebergio.File, error)
	openScanObject    func(string) (icebergio.File, error)
	stats             *ScanStats
	estimateRemaining *atomic.Int64
	estimateContext   context.Context
	dataPaths         map[string]int64
	deletePaths       map[string]struct{}
	manifestList      string
	readPhase         atomic.Bool
	cacheScope        string
	readObjectRange   func(string, s3ObjectIdentity, []byte, int64) (int, error)
	endpointScope     string
	openedData        sync.Map
	objectVersions    sync.Map
}

func openDataRoot(ctx context.Context, cfg config.IcebergCatalog) (*rootedIcebergIO, io.Closer, error) {
	root, err := cfg.DataRootURL()
	if err != nil {
		return nil, nil, err
	}
	if root.Scheme == "file" {
		if cfg.StorageProfile != "" {
			return nil, nil, errIcebergPath
		}
		dir, err := os.OpenRoot(root.Path)
		if err != nil {
			return nil, nil, scanError(ctx, "open data-root for", err)
		}
		fsys := &rootedIcebergIO{root: root, open: func(location string) (icebergio.File, error) {
			return dir.Open(strings.TrimPrefix(location, root.Path+"/"))
		}}
		return fsys, dir, nil
	}
	awsCfg, identityScope, err := icebergS3Config(ctx, cfg)
	if err != nil {
		return nil, nil, scanError(ctx, "configure S3 for", err)
	}
	client := s3.NewFromConfig(awsCfg)
	bucket, err := s3blob.OpenBucketV2(ctx, client, root.Host, nil)
	if err != nil {
		return nil, nil, scanError(ctx, "open S3 for", err)
	}
	extractLocation := blobfs.DefaultObjectLocationExtractor(root.Host, "s3")
	extractKey := blobfs.KeyExtractorFromObjectLocation(extractLocation)
	blob := blobfs.New(ctx, bucket, extractLocation)
	fsys := &rootedIcebergIO{root: root, open: blob.Open, s3Context: ctx, credentials: awsCfg.Credentials}
	getRange := func(ctx context.Context, key string, offset, length int64, validator, version string) (*s3.GetObjectOutput, error) {
		return openS3ObjectRange(ctx, bucket, key, offset, length, validator, version)
	}
	fsys.openScanObject = func(location string) (icebergio.File, error) {
		key, err := extractKey(location)
		if err != nil {
			return nil, errIcebergPath
		}
		return openS3ScanObject(ctx, bucket, key, location, getRange)
	}
	fsys.readObjectRange = func(location string, object s3ObjectIdentity, p []byte, offset int64) (int, error) {
		key, err := extractKey(location)
		if err != nil {
			return 0, errIcebergPath
		}
		return readPinnedS3Range(ctx, getRange, key, object, p, offset)
	}
	if config.GetGlobalConfig().Iceberg.FooterCache {
		fsys.endpointScope = identityDigest([]string{awsCfg.Region, aws.ToString(client.Options().BaseEndpoint), identityScope}, 32)
	}
	return fsys, bucket, nil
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
		if err := fsys.estimateContext.Err(); err != nil {
			return nil, err
		}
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
			file = &icebergScanFile{File: file, s3Context: fsys.s3Context}
		}
		return &estimateMetadataFile{File: file, ctx: fsys.estimateContext}, nil
	}
	if fsys.stats != nil {
		fsys.stats.firstIO.CompareAndSwap(0, time.Since(fsys.stats.started).Nanoseconds()+1)
	}
	size, isData := fsys.dataPaths[location]
	_, isDelete := fsys.deletePaths[location]
	open := fsys.open
	if (isData || isDelete) && fsys.openScanObject != nil {
		open = fsys.openScanObject
	}
	file, err := open(location)
	if err != nil {
		return nil, err
	}
	var footerKey parquetFooterKey
	var readRange func([]byte, int64) (int, error)
	if (isData || isDelete) && fsys.readObjectRange != nil {
		identity, err := openedS3Object(file)
		if err != nil {
			_ = file.Close()
			return nil, err
		}
		// Separate scan tasks can open the same Parquet file. Reject a change
		// between their opens before handing out a reader for a new version.
		if previous, _ := fsys.objectVersions.LoadOrStore(location, identity); previous != identity {
			_ = file.Close()
			return nil, errIcebergObjectChanged
		}
		readRange = func(p []byte, offset int64) (int, error) {
			return fsys.readObjectRange(location, identity, p, offset)
		}
		if isData && fsys.cacheScope != "" && identity.validator != "" && identity.size == size {
			footerKey = parquetFooterKey{scope: fsys.cacheScope, endpoint: fsys.endpointScope, location: location, object: identity}
		}
	}
	meta := scanObjectOther
	if fsys.stats != nil {
		fsys.stats.opens.Add(1)
		if !fsys.readPhase.Load() {
			phasePath := fsys.manifestList
			if fsys.root.Scheme == "file" {
				if parsed, err := url.Parse(phasePath); err == nil {
					phasePath = parsed.Path
				}
			}
			if phasePath == location {
				meta = scanObjectManifestList
			} else {
				meta = scanObjectManifest
			}
			fsys.stats.metaOpens[meta].Add(1)
		}
		if isData {
			if _, seen := fsys.openedData.LoadOrStore(location, struct{}{}); !seen {
				fsys.stats.dataOpened.Add(1)
			}
		}
	}
	if fsys.stats == nil && fsys.s3Context == nil {
		return file, nil
	}
	return &icebergScanFile{File: file, stats: fsys.stats, s3Context: fsys.s3Context, isData: isData, size: size, objectKind: meta, path: location, footerKey: footerKey, readObjectRange: readRange}, nil
}

func (*rootedIcebergIO) Remove(string) error { return errors.New("Iceberg data-root is read-only") }

// ScanStats collects I/O and Arrow allocation data for EXPLAIN ANALYZE.
type ScanStats struct {
	PlannedFiles            int
	PlannedDataBytes        int64
	PlannedUniqueDataFiles  int64
	PlannedScanBytes        int64
	PlanTime                time.Duration
	ReadConcurrency         int
	InitialReadConcurrency  int
	AutoReadTarget          int
	AdaptivePrefetch        bool
	PeakPrefetchBytes       int64
	RuntimeBucketProjection bool
	RuntimePlanning         bool
	RuntimeFileMetrics      bool
	RuntimeRowGroups        bool
	RuntimePartitions       int
	RuntimeFallback         string
	RuntimeDroppedTasks     int

	started           time.Time
	firstIO           atomic.Int64
	opens             atomic.Int64
	dataOpened        atomic.Int64
	dataBytesRead     atomic.Int64
	lateKeyPagesTotal atomic.Int64
	lateKeyCandidates atomic.Int64
	lateKeyPages      atomic.Int64
	lateKeyIndexBytes atomic.Int64
	latePages         atomic.Int64
	lateSkipped       atomic.Int64
	lateFallback      atomic.Int64
	bytesRead         atomic.Int64
	allocated         atomic.Int64
	peakAllocated     atomic.Int64
	metaOpens         [3]atomic.Int64
	metaBytes         [3]atomic.Int64
	footerReads       atomic.Int64
	footerBytes       atomic.Int64
	footerNanos       atomic.Int64
	footerCacheHits   atomic.Int64
	ProfileRowGroups  bool     // diagnostic only; decode already-read footer bytes, never fetch twice
	groupProfiles     sync.Map // path -> *groupReadProfile
}

type scanObjectKind int

const (
	scanObjectOther scanObjectKind = iota
	scanObjectManifestList
	scanObjectManifest
)

// ScanLayers profiles requests made through the file interface, not HTTP retry
// attempts. Footer reads cover recognized Parquet footer ranges on data files.
type ScanLayers struct {
	LateKeyPagesTotal, LateKeyCandidates, LateKeyPages, LateKeyIndexBytes int64
	LatePages, LateSkipped, LateFallback                                  int64
	FooterProfiledFiles, RowGroupsTotal, RowGroupsTouched                 int64
	ManifestListOpens, ManifestOpens, ManifestBytes                       int64
	FooterReads, FooterBytes                                              int64
	FooterTime                                                            time.Duration
	FooterCacheHits                                                       int64
}

// Layers returns the planning and Parquet footer counters for this scan.
func (s *ScanStats) Layers() ScanLayers {
	out := ScanLayers{ManifestListOpens: s.metaOpens[scanObjectManifestList].Load(), ManifestOpens: s.metaOpens[scanObjectManifest].Load(),
		ManifestBytes: s.metaBytes[scanObjectManifestList].Load() + s.metaBytes[scanObjectManifest].Load(), FooterReads: s.footerReads.Load(),
		FooterBytes: s.footerBytes.Load(), FooterTime: time.Duration(s.footerNanos.Load()), FooterCacheHits: s.footerCacheHits.Load(), LatePages: s.latePages.Load(),
		LateSkipped: s.lateSkipped.Load(), LateFallback: s.lateFallback.Load(),
		LateKeyPagesTotal: s.lateKeyPagesTotal.Load(), LateKeyCandidates: s.lateKeyCandidates.Load(), LateKeyPages: s.lateKeyPages.Load(), LateKeyIndexBytes: s.lateKeyIndexBytes.Load()}
	s.groupProfiles.Range(func(_, value any) bool {
		p := value.(*groupReadProfile)
		out.FooterProfiledFiles++
		out.RowGroupsTotal += int64(len(p.starts))
		for i := range p.touched {
			if p.touched[i].Load() {
				out.RowGroupsTouched++
			}
		}
		return true
	})
	return out
}

// Diagnostic proxy: a compressed column range request overlapping a known
// row group marks it as touched. This is not a count of decoded groups: a
// read-ahead request or dictionary probe may touch a group never decoded.
type groupReadProfile struct {
	starts, ends []int64
	touched      []atomic.Bool
}

func (s *ScanStats) profileFooter(path string, raw []byte, boundary int64) {
	// Bound diagnostic overhead and do not parse an encrypted footer here.
	if len(raw) > 4<<20 {
		return
	}
	if _, exists := s.groupProfiles.Load(path); exists {
		return
	}
	defer func() { // failures in optional diagnostics may not fail a scan
		_ = recover()
	}()
	footer, err := metadata.NewFileMetaData(raw, nil)
	if err != nil || footer.IsSetEncryptionAlgorithm() || footer.NumRowGroups() > 4096 {
		return
	}
	profile := &groupReadProfile{}
	for group := 0; group < footer.NumRowGroups(); group++ {
		rg := footer.RowGroup(group)
		start, end := boundary, int64(0)
		for col := 0; col < rg.NumColumns(); col++ {
			c, err := rg.ColumnChunk(col)
			if err != nil || c.FilePath() != "" {
				return
			}
			offset := c.DataPageOffset()
			if c.HasDictionaryPage() {
				offset = min(offset, c.DictionaryPageOffset())
			}
			length := c.TotalCompressedSize()
			if offset < 4 || offset >= boundary || length <= 0 || length > boundary-offset {
				return
			}
			start, end = min(start, offset), max(end, offset+length)
		}
		if start >= end || len(profile.ends) > 0 && start < profile.ends[len(profile.ends)-1] {
			return
		}
		profile.starts = append(profile.starts, start)
		profile.ends = append(profile.ends, end)
	}
	profile.touched = make([]atomic.Bool, len(profile.starts))
	s.groupProfiles.LoadOrStore(path, profile)
}

func (p *groupReadProfile) mark(offset, length int64) {
	i, _ := slices.BinarySearch(p.ends, offset)
	for ; i < len(p.starts) && p.starts[i] < offset+length; i++ {
		if p.ends[i] > offset {
			p.touched[i].Store(true)
		}
	}
}

// Snapshot returns metrics collected once an executor closes the scan.
func (s *ScanStats) Snapshot() (firstIO time.Duration, opens, bytesRead, peakArrow int64) {
	return time.Duration(max(s.firstIO.Load()-1, 0)), s.opens.Load(), s.bytesRead.Load(), s.peakAllocated.Load()
}

// DataIO excludes manifests and delete files. Opens are distinct data paths;
// byte counts reflect bytes returned to the reader, not transport retries.
func (s *ScanStats) DataIO() (opened, bytesRead int64) {
	return s.dataOpened.Load(), s.dataBytesRead.Load()
}

// ArrowBytes returns the current allocation tracked by the Arrow scan allocator.
func (s *ScanStats) ArrowBytes() int64 { return s.allocated.Load() }

// Iceberg streams entries between reads. Check the deadline at the I/O
// boundary too, including while reading the snapshot's manifest list.
type estimateMetadataFile struct {
	icebergio.File
	ctx context.Context
}

func (f *estimateMetadataFile) Read(p []byte) (int, error) {
	if err := f.ctx.Err(); err != nil {
		return 0, err
	}
	return f.File.Read(p)
}

type icebergScanFile struct {
	icebergio.File
	stats           *ScanStats
	s3Context       context.Context
	isData          bool
	size            int64
	objectKind      scanObjectKind
	path            string
	plainFooter     atomic.Bool
	footerStart     atomic.Int64
	footerKey       parquetFooterKey
	readObjectRange func([]byte, int64) (int, error)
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
		f.stats.metaBytes[f.objectKind].Add(int64(n))
		if f.isData {
			f.stats.dataBytesRead.Add(int64(n))
		}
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
	var start time.Time
	lower := f.footerStart.Load()
	cacheable := f.footerKey.scope != ""
	if (f.stats != nil || cacheable) && f.isData && (offset >= f.size-8 || lower > 0 && offset >= lower) {
		start = time.Now()
	}
	var n int
	var err error
	if f.s3Context != nil && f.s3Context.Err() != nil {
		return 0, f.s3Context.Err()
	}
	footerRange := cacheable && (offset == f.size-8 && len(p) == 8 || f.plainFooter.Load() && lower > 0 && offset == lower && int64(len(p)) == f.size-8-lower && len(p) <= maxFooterCacheEntry)
	if footerRange {
		key := f.footerKey
		key.offset, key.length = offset, len(p)
		raw, hit := parquetFooters.get(key)
		if hit {
			if f.stats != nil {
				f.stats.footerCacheHits.Add(1)
			}
			n = copy(p, raw)
		} else {
			n, err = f.readObjectRange(p, offset)
			if err == nil && (offset != f.size-8 || n == 8 && bytes.Equal(p[4:8], []byte("PAR1"))) {
				parquetFooters.put(key, p[:n])
			}
		}
	} else if f.readObjectRange != nil {
		n, err = f.readObjectRange(p, offset)
	} else {
		n, err = f.File.ReadAt(p, offset)
	}

	if !start.IsZero() && n > 0 {
		if offset == f.size-8 && n == 8 && (bytes.Equal(p[4:8], []byte("PAR1")) || bytes.Equal(p[4:8], []byte("PARE"))) {
			f.plainFooter.Store(bytes.Equal(p[4:8], []byte("PAR1")))
			lower = max(0, f.size-8-int64(binary.LittleEndian.Uint32(p[:4])))
			f.footerStart.Store(lower)
		}
		if f.stats != nil && lower > 0 && offset >= lower {
			f.stats.footerReads.Add(1)
			f.stats.footerBytes.Add(int64(n))
			f.stats.footerNanos.Add(time.Since(start).Nanoseconds())
			if f.stats.ProfileRowGroups && f.plainFooter.Load() && offset == lower && int64(n) == f.size-8-lower {
				f.stats.profileFooter(f.path, p[:n], lower)
			}
		}
	} else if f.stats != nil && f.isData && f.stats.ProfileRowGroups && n > 0 {
		if profile, ok := f.stats.groupProfiles.Load(f.path); ok {
			profile.(*groupReadProfile).mark(offset, int64(n))
		}
	}
	if f.stats != nil {
		f.stats.bytesRead.Add(int64(n))
		f.stats.metaBytes[f.objectKind].Add(int64(n))
		if f.isData {
			f.stats.dataBytesRead.Add(int64(n))
		}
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
