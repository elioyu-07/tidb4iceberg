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
	"fmt"
	"iter"
	"math"
	"time"
	"unicode/utf8"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/iceberg-go"
	"github.com/pingcap/tidb/pkg/externaltable"
	"github.com/pingcap/tidb/pkg/externaltable/scanapi"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/execdetails"
)

type batchReader struct {
	opts                           scanapi.ReadOptions
	source                         *ScanSource
	scanCtx                        context.Context
	closeScan                      func() error
	next                           func() (arrow.RecordBatch, error, bool)
	stop                           func()
	record                         arrow.RecordBatch
	row                            int
	ordinals                       []int
	stats                          *ScanStats
	filter                         iceberg.BooleanExpression
	runtimeFilter                  *RuntimePartitionFilter
	bucketProjection               *RuntimeBucketProjection
	runtimeStatus, runtimeFallback string
	runtimeKeys                    int
	buildWait                      time.Duration
	tryMetadataCount               bool
	metadataCount                  *int64
	tryMetadataAggregate           *scanapi.MetadataAggregate
	metadataAggregate              *types.Datum
	skipScan                       bool
}

type icebergBatchPlan struct {
	source *ScanSource
	filter iceberg.BooleanExpression
}

func (p icebergBatchPlan) NewReader(opts scanapi.ReadOptions) scanapi.Reader {
	return &batchReader{opts: opts, source: p.source, filter: p.filter}
}

func (e *batchReader) Open(ctx context.Context) error {
	e.scanCtx = ctx
	e.runtimeFilter = nil
	e.runtimeStatus, e.runtimeFallback = "", ""
	e.runtimeKeys, e.buildWait = 0, 0
	e.metadataCount = nil
	e.metadataAggregate = nil
	e.skipScan = false
	e.stats = &ScanStats{ProfileRowGroups: e.opts.ProfileRowGroups}
	if f := e.opts.JoinFilter; f != nil {
		if e.opts.DisableRuntimePruning {
			e.runtimeStatus, e.runtimeFallback = "off", "session disabled"
		} else if f.Fallback != "" {
			e.runtimeStatus, e.runtimeFallback = "fallback", f.Fallback
		} else {
			e.runtimeStatus = "pending"
			return nil // The join hands off a complete result before the first Next.
		}
	}
	return e.openScan()
}

func (e *batchReader) BuildKeyProjection() (func(), func(externaltable.BuildKey) bool) {
	projection := e.source.NewRuntimeBucketProjection(int(e.opts.JoinFilter.FieldID))
	e.bucketProjection = projection
	if projection == nil {
		return nil, nil
	}
	return projection.Reset, func(key externaltable.BuildKey) bool { return projection.Add(key.Number) }
}

func (e *batchReader) EncodeBuildKey(row chunk.Row, index int) (externaltable.BuildKey, bool) {
	switch e.opts.JoinFilter.KeyKind {
	case externaltable.JoinKeyInt32, externaltable.JoinKeyInt64:
		return externaltable.BuildKey{Number: row.GetInt64(index)}, true
	case externaltable.JoinKeyString:
		text := row.GetString(index)
		return externaltable.BuildKey{Text: text}, utf8.ValidString(text)
	case externaltable.JoinKeyDate, externaltable.JoinKeyTimestamp, externaltable.JoinKeyTimestampWithZone:
		value := row.GetTime(index)
		loc := time.UTC
		withZone := e.opts.JoinFilter.KeyKind == externaltable.JoinKeyTimestampWithZone
		if withZone {
			loc = e.opts.Location
		}
		instant, err := value.GoTime(loc)
		if err != nil || value.Year() < 1 {
			return externaltable.BuildKey{}, false
		}
		if withZone && ambiguousIcebergInstant(instant) {
			return externaltable.BuildKey{}, false
		}
		if e.opts.JoinFilter.KeyKind == externaltable.JoinKeyDate {
			return externaltable.BuildKey{Number: instant.Unix() / 86400}, true
		}
		return externaltable.BuildKey{Number: instant.UnixMicro()}, true
	default:
		return externaltable.BuildKey{}, false
	}
}

// TiDB compares the local wall time stored in its chunks. During a timezone
// overlap two instants can yield the same wall clock time. A single partition
// attribution is unsound then, so use the unfiltered path.
func ambiguousIcebergInstant(t time.Time) bool {
	start, end := t.ZoneBounds()
	_, offset := t.Zone()
	for i, bound := range []time.Time{start, end} {
		if bound.IsZero() {
			continue
		}
		if i == 0 {
			bound = bound.Add(-time.Nanosecond)
		}
		_, other := bound.Zone()
		if delta := offset - other; delta != 0 {
			alternate := t.Add(time.Duration(delta) * time.Second)
			_, actual := alternate.Zone()
			if actual == other {
				return true
			}
		}
	}
	return false
}

func (e *batchReader) ApplyBuildKeys(result externaltable.BuildKeyResult) {
	e.buildWait = result.Wait
	if result.Fallback != "" {
		e.runtimeStatus, e.runtimeFallback = "fallback", result.Fallback
		return
	}
	f := e.opts.JoinFilter
	if result.Projected {
		if e.bucketProjection == nil {
			e.runtimeStatus, e.runtimeFallback = "fallback", "no build key projection"
			return
		}
		e.runtimeStatus = "applied"
		e.runtimeFilter = e.bucketProjection.Filter()
		e.stats.RuntimeBucketProjection = true
		return
	}
	e.runtimeKeys = len(result.Keys)
	literals := make([]iceberg.Literal, 0, e.runtimeKeys)
	for key := range result.Keys {
		switch f.KeyKind {
		case externaltable.JoinKeyInt32:
			if key.Number >= math.MinInt32 && key.Number <= math.MaxInt32 {
				literals = append(literals, iceberg.NewLiteral(int32(key.Number)))
			}
		case externaltable.JoinKeyInt64:
			literals = append(literals, iceberg.NewLiteral(key.Number))
		case externaltable.JoinKeyString:
			literals = append(literals, iceberg.NewLiteral(key.Text))
		case externaltable.JoinKeyDate:
			literals = append(literals, iceberg.NewLiteral(iceberg.Date(key.Number)))
		case externaltable.JoinKeyTimestamp, externaltable.JoinKeyTimestampWithZone:
			literals = append(literals, iceberg.NewLiteral(iceberg.Timestamp(key.Number)))
		}
	}
	if len(literals) == 0 {
		e.skipScan = true
		e.runtimeStatus = "empty"
		return
	}
	e.runtimeStatus = "applied"
	e.runtimeFilter = &RuntimePartitionFilter{FieldID: int(f.FieldID), Keys: literals}
}

func (e *batchReader) openScan() error {
	fields := make([]string, len(e.opts.Columns))
	for i, col := range e.opts.Columns {
		fields[i] = col.Name.O
	}
	opened, err := e.source.OpenWithRuntimeFilter(e.scanCtx, fields, e.filter, e.opts.BatchSize, e.stats, e.tryMetadataCount, e.tryMetadataAggregate, e.runtimeFilter)
	if err != nil {
		return err
	}
	e.closeScan = opened.Close
	e.metadataCount = opened.MetadataCount
	e.metadataAggregate = opened.MetadataAggregate
	if e.metadataCount != nil {
		e.skipScan = true
		return nil
	}
	if e.metadataAggregate != nil {
		e.skipScan = true
		return nil
	}
	e.ordinals = make([]int, len(fields))
	for i, field := range fields {
		index := opened.Schema.FieldIndices(field)
		if len(index) != 1 {
			_ = e.closeScan()
			e.closeScan = nil
			return fmt.Errorf("Iceberg scan schema does not contain exactly one field named %q", field)
		}
		e.ordinals[i] = index[0]
	}
	e.next, e.stop = iter.Pull2(opened.Records)
	e.row = 0
	return nil
}

func (e *batchReader) Next(ctx context.Context, req *chunk.Chunk) error {
	req.Reset()
	if req.NumCols() == 0 {
		req.SetNumVirtualRows(0)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if e.skipScan {
		return nil
	}
	if e.next == nil {
		if err := e.openScan(); err != nil {
			return err
		}
	}
	for !req.IsFull() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if e.record == nil {
			record, err, ok := e.next()
			if !ok || err != nil {
				return err
			}
			e.record = record
			if e.opts.TrackBytes != nil {
				// Account for workers' Arrow allocations at batch handoff so
				// the session's memory-quota action runs on the executor thread.
				e.opts.TrackBytes(e.stats.ArrowBytes())
			}
		}
		n := int(min(int64(req.RequiredRows()-req.NumRows()), e.record.NumRows()-int64(e.row)))
		if n != 0 {
			if err := e.appendBatch(ctx, req, e.row, e.row+n); err != nil {
				return err
			}
			e.row += n
		}
		if int64(e.row) == e.record.NumRows() {
			e.record.Release()
			e.record = nil
			e.row = 0
		}
	}
	return nil
}

// appendBatch copies a span in the current Arrow record into an output Chunk.
// The Arrow buffers may be released as soon as the record has been consumed.
func (e *batchReader) appendBatch(ctx context.Context, req *chunk.Chunk, lo, hi int) error {
	if len(e.ordinals) == 0 {
		req.SetNumVirtualRows(req.NumRows() + hi - lo)
		return nil
	}
	for i, ordinal := range e.ordinals {
		if err := ctx.Err(); err != nil {
			return err
		}
		value := e.record.Column(ordinal)
		if dates, ok := value.(*array.Date32); ok {
			if err := e.appendDates(req.Column(i), dates, lo, hi); err != nil {
				return err
			}
			continue
		}
		if value.NullN() == 0 {
			col := req.Column(i)
			switch v := value.(type) {
			case *array.Int64:
				col.AppendInt64Batch(v.Int64Values()[lo:hi])
				continue
			case *array.String:
				off := v.ValueOffsets()
				chunk.AppendStringBatch(col, v.ValueBytes()[off[lo]-off[0]:off[hi]-off[0]], off[lo:hi+1])
				continue
			case *array.LargeString:
				off := v.ValueOffsets()
				chunk.AppendStringBatch(col, v.ValueBytes()[off[lo]-off[0]:off[hi]-off[0]], off[lo:hi+1])
				continue
			}
		}
		for row := lo; row < hi; row++ {
			if value.IsNull(row) {
				req.AppendNull(i)
				continue
			}
			if err := e.appendValue(req, i, value, row); err != nil {
				return err
			}
		}
	}
	return nil
}

// appendDates converts an Arrow span to SQL DATE without the generic scalar
// dispatch. Reuse the previous checked value for consecutive identical days;
// repeated values are common in data partitioned by date.
func (e *batchReader) appendDates(col *chunk.Column, dates *array.Date32, lo, hi int) error {
	var last arrow.Date32
	var value types.Time
	haveLast := false
	nullable := dates.NullN() != 0
	for offset, day := range dates.Date32Values()[lo:hi] {
		if nullable && dates.IsNull(lo+offset) {
			col.AppendNull()
			continue
		}
		if !haveLast || last != day {
			// DATE32 represents UTC epoch days. Unix seconds avoid AddDate
			// normalization, and midnight has no subsecond part to round.
			year, month, dom := time.Unix(int64(day)*86400, 0).UTC().Date()
			if year < 1 || year > 9999 {
				return errors.New("Iceberg timestamp is outside the TiDB date range")
			}
			value = types.NewTime(types.FromDate(year, int(month), dom, 0, 0, 0, 0), mysql.TypeDate, 0)
			if err := value.Check(e.opts.TypeContext); err != nil {
				return err
			}
			last, haveLast = day, true
		}
		col.AppendTime(value)
	}
	return nil
}

func (e *batchReader) Close() error {
	if e.record != nil {
		e.record.Release()
		e.record = nil
	}
	if e.stop != nil {
		e.stop()
		e.stop = nil
	}
	e.next = nil
	e.scanCtx = nil
	var err error
	if e.closeScan != nil {
		err = e.closeScan()
		e.closeScan = nil
	}
	if e.stats != nil && e.opts.PublishStats != nil {
		firstIO, opens, bytesRead, peakArrow := e.stats.Snapshot()
		dataFiles, dataBytes := e.stats.DataIO()
		if e.stats.RuntimeFallback != "" {
			e.runtimeStatus, e.runtimeFallback = "fallback", e.stats.RuntimeFallback
		}
		e.opts.PublishStats(&icebergRuntimeStats{
			firstIO: firstIO, files: int64(e.stats.PlannedFiles), opens: opens, bytesRead: bytesRead, peakArrow: peakArrow,
			runtimeStatus: e.runtimeStatus, runtimeFallback: e.runtimeFallback, buildWait: e.buildWait, runtimeKeys: e.runtimeKeys,
			runtimePlanning: e.stats.RuntimePlanning, runtimeFileMetrics: e.stats.RuntimeFileMetrics, runtimeRowGroups: e.stats.RuntimeRowGroups, runtimeBucketProjection: e.stats.RuntimeBucketProjection, partitions: e.stats.RuntimePartitions, droppedTasks: e.stats.RuntimeDroppedTasks, dataFiles: dataFiles, dataBytes: dataBytes,
			planTime: e.stats.PlanTime, plannedDataBytes: e.stats.PlannedDataBytes, plannedScanBytes: e.stats.PlannedScanBytes, layers: e.stats.Layers(), plannedUniqueDataFiles: e.stats.PlannedUniqueDataFiles,
			initialReadConcurrency: e.stats.InitialReadConcurrency, readConcurrency: e.stats.ReadConcurrency, autoReadTarget: e.stats.AutoReadTarget, adaptivePrefetch: e.stats.AdaptivePrefetch, peakPrefetchBytes: e.stats.PeakPrefetchBytes, metadataCount: e.metadataCount != nil, metadataAggregate: e.metadataAggregate != nil,
		})
	}
	e.stats = nil
	e.metadataCount = nil
	return err
}

func (e *batchReader) appendValue(req *chunk.Chunk, col int, data arrow.Array, row int) error {
	switch values := data.(type) {
	case *array.Boolean:
		var value int64
		if values.Value(row) {
			value = 1
		}
		req.AppendInt64(col, value)
	case *array.Int32:
		req.AppendInt64(col, int64(values.Value(row)))
	case *array.Int64:
		req.AppendInt64(col, values.Value(row))
	case *array.Float32:
		req.AppendFloat32(col, values.Value(row))
	case *array.Float64:
		req.AppendFloat64(col, values.Value(row))
	case *array.String:
		req.AppendString(col, values.Value(row))
	case *array.LargeString:
		req.AppendString(col, values.Value(row))
	case *array.Binary:
		req.AppendBytes(col, values.Value(row))
	case *array.LargeBinary:
		req.AppendBytes(col, values.Value(row))
	case *array.Struct, *array.List, *array.LargeList, *array.Map:
		value, err := icebergJSONValue(data, row, 0)
		if err != nil {
			return fmt.Errorf("cannot read nested Iceberg column %q: %w", e.opts.Columns[col].Name.O, err)
		}
		j, err := types.CreateBinaryJSONWithCheck(value)
		if err != nil {
			return fmt.Errorf("cannot encode nested Iceberg column %q: %w", e.opts.Columns[col].Name.O, err)
		}
		req.AppendJSON(col, j)
	case *array.FixedSizeBinary:
		req.AppendBytes(col, values.Value(row))
	case *extensions.UUIDArray:
		req.AppendString(col, values.Value(row).String())
	case *array.Decimal128:
		var decimal types.MyDecimal
		scale := values.DataType().(*arrow.Decimal128Type).Scale
		if err := decimal.FromString([]byte(values.Value(row).ToString(scale))); err != nil {
			return err
		}
		req.AppendMyDecimal(col, &decimal)
	case *array.Time64:
		unit := values.DataType().(*arrow.Time64Type).Unit
		if unit != arrow.Microsecond {
			return fmt.Errorf("unexpected Iceberg time unit %s", unit)
		}
		req.AppendDuration(col, types.Duration{Duration: time.Duration(values.Value(row)) * time.Microsecond, Fsp: 6})
	case *array.Timestamp:
		dt := values.DataType().(*arrow.TimestampType)
		value := values.Value(row).ToTime(dt.Unit).UTC()
		tp := e.opts.Columns[col].GetType()
		if tp == mysql.TypeTimestamp {
			value = value.In(e.opts.Location)
		}
		return e.appendTime(req, col, value, tp, 6)
	default:
		return fmt.Errorf("unsupported Iceberg Arrow column type %s", data.DataType())
	}
	return nil
}

func (e *batchReader) appendTime(req *chunk.Chunk, col int, input time.Time, tp byte, fsp int) error {
	if input.Year() < 1 || input.Year() > 9999 {
		return errors.New("Iceberg timestamp is outside the TiDB date range")
	}
	value := types.NewTime(types.FromGoTime(input), tp, fsp)
	if err := value.Check(e.opts.TypeContext); err != nil {
		return err
	}
	req.AppendTime(col, value)
	return nil
}

func (e *batchReader) EnableMetadataCount() { e.tryMetadataCount = true }

func (e *batchReader) EnableMetadataAggregate(aggregate scanapi.MetadataAggregate) {
	e.tryMetadataAggregate = &aggregate
}

func (e *batchReader) MetadataRowCount() (int64, bool) {
	if e.metadataCount == nil {
		return 0, false
	}
	return *e.metadataCount, true
}

func (e *batchReader) MetadataAggregateValue() (types.Datum, bool) {
	if e.metadataAggregate == nil {
		return types.Datum{}, false
	}
	return *e.metadataAggregate, true
}

type icebergRuntimeStats struct {
	layers                                                  ScanLayers
	firstIO, planTime                                       time.Duration
	plannedDataBytes                                        int64
	plannedScanBytes, plannedUniqueDataFiles                int64
	initialReadConcurrency, readConcurrency, autoReadTarget int
	adaptivePrefetch                                        bool
	peakPrefetchBytes                                       int64
	metadataCount                                           bool
	metadataAggregate                                       bool
	files, opens, bytesRead, peakArrow                      int64
	runtimeStatus, runtimeFallback                          string
	runtimePlanning                                         bool
	runtimeFileMetrics                                      bool
	runtimeRowGroups                                        bool
	runtimeBucketProjection                                 bool
	runtimeKeys, partitions, droppedTasks                   int
	dataFiles, dataBytes                                    int64
	buildWait                                               time.Duration
}

func (s *icebergRuntimeStats) String() string {
	info := fmt.Sprintf("iceberg: {first_io: %s, files: %d, opens: %d, read_bytes: %d, peak_arrow_bytes: %d, plan_time: %s, planned_data_bytes: %d, readers: %d",
		execdetails.FormatDuration(s.firstIO), s.files, s.opens, s.bytesRead, s.peakArrow, execdetails.FormatDuration(s.planTime), s.plannedDataBytes, s.readConcurrency)
	info += fmt.Sprintf(", planned_unique_data_files: %d, planned_scan_bytes: %d", s.plannedUniqueDataFiles, s.plannedScanBytes)
	info += fmt.Sprintf(", manifest_list_opens: %d, manifest_opens: %d, manifest_bytes: %d, footer_reads: %d, footer_bytes: %d, footer_time: %s, footer_cache_hits: %d", s.layers.ManifestListOpens, s.layers.ManifestOpens, s.layers.ManifestBytes, s.layers.FooterReads, s.layers.FooterBytes, execdetails.FormatDuration(s.layers.FooterTime), s.layers.FooterCacheHits)
	info += fmt.Sprintf(", footer_profiled_files: %d, row_groups_total: %d, row_groups_touched: %d", s.layers.FooterProfiledFiles, s.layers.RowGroupsTotal, s.layers.RowGroupsTouched)
	if s.layers.LatePages+s.layers.LateSkipped+s.layers.LateFallback > 0 {
		info += fmt.Sprintf(", late_string_pages: %d, late_string_skipped: %d, late_fallback_files: %d", s.layers.LatePages, s.layers.LateSkipped, s.layers.LateFallback)
	}
	if s.layers.LateKeyIndexBytes > 0 {
		info += fmt.Sprintf(", late_key_total: %d, late_key_candidates: %d, late_key_pages: %d, late_key_index_bytes: %d", s.layers.LateKeyPagesTotal, s.layers.LateKeyCandidates, s.layers.LateKeyPages, s.layers.LateKeyIndexBytes)
	}
	if s.autoReadTarget > 0 {
		info += fmt.Sprintf(", auto_reader_target: %d", s.autoReadTarget)
	}
	if s.adaptivePrefetch {
		info += fmt.Sprintf(", adaptive_prefetch: true, initial_readers: %d, peak_prefetch_estimated_bytes: %d", s.initialReadConcurrency, s.peakPrefetchBytes)
	}
	if s.metadataCount {
		info += ", metadata_count: true"
	}
	if s.metadataAggregate {
		info += ", metadata_aggregate: true"
	}
	info += fmt.Sprintf(", data_files_opened: %d, data_read_bytes: %d", s.dataFiles, s.dataBytes)
	if s.runtimeStatus != "" {
		info += ", runtime_pruning: " + s.runtimeStatus
		if s.runtimeBucketProjection {
			info += ", build_keys: >4096, runtime_stage: bucket projection"
		} else {
			info += fmt.Sprintf(", build_keys: %d", s.runtimeKeys)
		}
		info += fmt.Sprintf(", matched_partitions: %d, dropped_tasks: %d, build_wait: %s",
			s.partitions, s.droppedTasks, execdetails.FormatDuration(s.buildWait))
		if s.runtimePlanning {
			info += ", runtime_stage: manifest planning"
		} else if s.runtimeFileMetrics {
			info += ", runtime_stage: file metrics"
		}
		if s.runtimeRowGroups {
			info += ", runtime_row_group_filter: true"
		}
		if s.runtimeFallback != "" {
			info += ", fallback: " + s.runtimeFallback
		}
	}
	return info + "}"
}

func (s *icebergRuntimeStats) Merge(other execdetails.RuntimeStats) {
	n := other.(*icebergRuntimeStats)
	if s.firstIO == 0 || (n.firstIO != 0 && n.firstIO < s.firstIO) {
		s.firstIO = n.firstIO
	}
	s.planTime += n.planTime
	s.plannedDataBytes += n.plannedDataBytes
	s.plannedScanBytes += n.plannedScanBytes
	s.plannedUniqueDataFiles += n.plannedUniqueDataFiles
	s.layers.ManifestListOpens += n.layers.ManifestListOpens
	s.layers.ManifestOpens += n.layers.ManifestOpens
	s.layers.ManifestBytes += n.layers.ManifestBytes
	s.layers.FooterReads += n.layers.FooterReads
	s.layers.FooterBytes += n.layers.FooterBytes
	s.layers.FooterTime += n.layers.FooterTime
	s.layers.FooterCacheHits += n.layers.FooterCacheHits
	s.layers.FooterProfiledFiles += n.layers.FooterProfiledFiles
	s.layers.RowGroupsTotal += n.layers.RowGroupsTotal
	s.layers.LateKeyPagesTotal += n.layers.LateKeyPagesTotal
	s.layers.LateKeyCandidates += n.layers.LateKeyCandidates
	s.layers.LateKeyPages += n.layers.LateKeyPages
	s.layers.LateKeyIndexBytes += n.layers.LateKeyIndexBytes
	s.layers.LatePages += n.layers.LatePages
	s.layers.LateSkipped += n.layers.LateSkipped
	s.layers.LateFallback += n.layers.LateFallback
	s.layers.RowGroupsTouched += n.layers.RowGroupsTouched
	s.readConcurrency = max(s.readConcurrency, n.readConcurrency)
	s.initialReadConcurrency = max(s.initialReadConcurrency, n.initialReadConcurrency)
	s.autoReadTarget = max(s.autoReadTarget, n.autoReadTarget)
	s.adaptivePrefetch = s.adaptivePrefetch || n.adaptivePrefetch
	s.peakPrefetchBytes = max(s.peakPrefetchBytes, n.peakPrefetchBytes)
	s.metadataCount = s.metadataCount && n.metadataCount
	s.metadataAggregate = s.metadataAggregate && n.metadataAggregate
	s.files += n.files
	s.opens += n.opens
	s.bytesRead += n.bytesRead
	s.peakArrow = max(s.peakArrow, n.peakArrow)
	s.dataFiles += n.dataFiles
	s.dataBytes += n.dataBytes
	s.buildWait += n.buildWait
	s.runtimeKeys += n.runtimeKeys
	s.partitions += n.partitions
	s.droppedTasks += n.droppedTasks
	s.runtimePlanning = s.runtimePlanning || n.runtimePlanning
	s.runtimeFileMetrics = s.runtimeFileMetrics || n.runtimeFileMetrics
	s.runtimeRowGroups = s.runtimeRowGroups || n.runtimeRowGroups
	s.runtimeBucketProjection = s.runtimeBucketProjection || n.runtimeBucketProjection
	if n.runtimeStatus != "" {
		s.runtimeStatus, s.runtimeFallback = n.runtimeStatus, n.runtimeFallback
	}
}

func (s *icebergRuntimeStats) Clone() execdetails.RuntimeStats {
	cloned := *s
	return &cloned
}

func (*icebergRuntimeStats) Tp() int { return execdetails.TpIcebergRuntimeStats }
