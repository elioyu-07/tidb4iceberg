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

package executor

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/iceberg-go"
	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/icebergcatalog"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/privilege"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/pingcap/tidb/pkg/util/execdetails"
	"github.com/pingcap/tidb/pkg/util/memory"
)

type icebergScanExec struct {
	exec.BaseExecutor
	plan             *plannercore.PhysicalMemTable
	scanCtx          context.Context
	cancel           context.CancelFunc
	closeScan        func() error
	next             func() (arrow.RecordBatch, error, bool)
	stop             func()
	record           arrow.RecordBatch
	row              int
	ordinals         []int
	stats            *icebergcatalog.ScanStats
	memTracker       *memory.Tracker
	filter           iceberg.BooleanExpression
	runtimeRanges    string
	tryMetadataCount bool
	metadataCount    *int64
	skipScan         bool
}

func findIcebergJoinFilterScan(probe exec.Executor, joinID int) *icebergScanExec {
	for {
		switch e := probe.(type) {
		case *icebergScanExec:
			if filter := e.plan.IcebergJoinFilter; filter != nil && filter.JoinID == joinID {
				return e
			}
			return nil
		case *SelectionExec, *ProjectionExec:
			probe = probe.AllChildren()[0]
		default:
			return nil
		}
	}
}

func (e *icebergScanExec) Open(ctx context.Context) error {
	vars := e.Ctx().GetSessionVars()
	pm := privilege.GetPrivilegeManager(e.Ctx())
	if pm != nil && !pm.RequestIcebergSelect(vars.ActiveRoles, icebergcatalog.GrantDB(e.plan.IcebergScan.Config), e.plan.Table.Name.O, e.plan.IcebergScan.PrivilegeKey) {
		user, host := auth.GetUserAndHostName(vars.User)
		return exeerrors.ErrTableaccessDenied.GenWithStackByArgs("SELECT", user, host, e.plan.Table.Name.O)
	}
	e.scanCtx, e.cancel = context.WithCancel(ctx)
	e.filter = e.plan.IcebergFilter()
	e.runtimeRanges = ""
	e.metadataCount = nil
	e.skipScan = false
	e.stats = &icebergcatalog.ScanStats{}
	if vars.StmtCtx.MemTracker != nil {
		e.memTracker = memory.NewTracker(e.ID(), -1)
		e.memTracker.AttachTo(vars.StmtCtx.MemTracker)
	}
	if e.plan.IcebergJoinFilter != nil {
		return nil // The hash join supplies the build keys before the first Next.
	}
	return e.openScan()
}

func (e *icebergScanExec) applyBuildKeyFilter(keys map[int64]struct{}) {
	if keys == nil {
		e.runtimeRanges = "skipped (too many build keys)"
		return
	}
	column := e.plan.IcebergJoinFilter.Column
	var ranges strings.Builder
	literals := make([]iceberg.Literal, 0, len(keys))
	for _, key := range slices.Sorted(maps.Keys(keys)) {
		if column.GetType() == mysql.TypeLong {
			if key < math.MinInt32 || key > math.MaxInt32 {
				continue
			}
			literals = append(literals, iceberg.NewLiteral(int32(key)))
		} else {
			literals = append(literals, iceberg.NewLiteral(key))
		}
		if e.Ctx().GetSessionVars().StmtCtx.RuntimeStatsColl != nil {
			if ranges.Len() > 0 {
				ranges.WriteString(", ")
			}
			fmt.Fprintf(&ranges, "[%d,%d]", key, key)
		}
	}
	if len(literals) == 0 {
		e.skipScan = true
		e.runtimeRanges = "empty"
		return
	}
	e.runtimeRanges = ranges.String()
	dynamic := iceberg.SetPredicate(iceberg.OpIn, iceberg.Reference(column.Name.O), literals)
	if e.filter != nil {
		dynamic = iceberg.NewAnd(e.filter, dynamic)
	}
	e.filter = dynamic
}

func (e *icebergScanExec) openScan() error {
	fields := make([]string, len(e.plan.Columns))
	for i, col := range e.plan.Columns {
		fields[i] = col.Name.O
	}
	opened, err := e.plan.IcebergScan.Open(e.scanCtx, fields, e.filter, e.MaxChunkSize(), e.stats, e.tryMetadataCount)
	if err != nil {
		e.cancel()
		return err
	}
	e.closeScan = opened.Close
	e.metadataCount = opened.MetadataCount
	if e.metadataCount != nil {
		e.skipScan = true
		return nil
	}
	e.ordinals = make([]int, len(fields))
	for i, field := range fields {
		index := opened.Schema.FieldIndices(field)
		if len(index) != 1 {
			e.cancel()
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

func (e *icebergScanExec) Next(ctx context.Context, req *chunk.Chunk) error {
	req.Reset()
	if req.NumCols() == 0 {
		req.SetNumVirtualRows(0)
	}
	stopCancel := context.AfterFunc(ctx, e.cancel)
	defer stopCancel()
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
			if e.memTracker != nil {
				// Account for workers' Arrow allocations at batch handoff so
				// the session's memory-quota action runs on the executor thread.
				e.memTracker.ReplaceBytesUsed(e.stats.ArrowBytes())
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
func (e *icebergScanExec) appendBatch(ctx context.Context, req *chunk.Chunk, lo, hi int) error {
	if len(e.ordinals) == 0 {
		req.SetNumVirtualRows(req.NumRows() + hi - lo)
		return nil
	}
	for i, ordinal := range e.ordinals {
		if err := ctx.Err(); err != nil {
			return err
		}
		value := e.record.Column(ordinal)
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

func (e *icebergScanExec) Close() error {
	if e.cancel != nil {
		e.cancel()
		e.cancel = nil
	}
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
	if e.memTracker != nil {
		e.memTracker.Detach()
		e.memTracker = nil
	}
	if coll := e.Ctx().GetSessionVars().StmtCtx.RuntimeStatsColl; e.stats != nil && coll != nil {
		firstIO, opens, bytesRead, peakArrow := e.stats.Snapshot()
		coll.RegisterStats(e.ID(), &icebergRuntimeStats{
			firstIO: firstIO, files: int64(e.stats.PlannedFiles), opens: opens, bytesRead: bytesRead, peakArrow: peakArrow,
			runtimeRanges: e.runtimeRanges, planTime: e.stats.PlanTime, plannedDataBytes: e.stats.PlannedDataBytes,
			readConcurrency: e.stats.ReadConcurrency, metadataCount: e.metadataCount != nil,
		})
	}
	e.stats = nil
	e.metadataCount = nil
	return err
}

func (e *icebergScanExec) appendValue(req *chunk.Chunk, col int, data arrow.Array, row int) error {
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
			return fmt.Errorf("cannot read nested Iceberg column %q: %w", e.plan.Columns[col].Name.O, err)
		}
		j, err := types.CreateBinaryJSONWithCheck(value)
		if err != nil {
			return fmt.Errorf("cannot encode nested Iceberg column %q: %w", e.plan.Columns[col].Name.O, err)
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
	case *array.Date32:
		return e.appendTime(req, col, values.Value(row).ToTime(), mysql.TypeDate, 0)
	case *array.Time64:
		unit := values.DataType().(*arrow.Time64Type).Unit
		if unit != arrow.Microsecond {
			return fmt.Errorf("unexpected Iceberg time unit %s", unit)
		}
		req.AppendDuration(col, types.Duration{Duration: time.Duration(values.Value(row)) * time.Microsecond, Fsp: 6})
	case *array.Timestamp:
		dt := values.DataType().(*arrow.TimestampType)
		value := values.Value(row).ToTime(dt.Unit).UTC()
		tp := e.plan.Columns[col].GetType()
		if tp == mysql.TypeTimestamp {
			value = value.In(e.Ctx().GetSessionVars().Location())
		}
		return e.appendTime(req, col, value, tp, 6)
	default:
		return fmt.Errorf("unsupported Iceberg Arrow column type %s", data.DataType())
	}
	return nil
}

func (e *icebergScanExec) appendTime(req *chunk.Chunk, col int, input time.Time, tp byte, fsp int) error {
	if input.Year() < 1 || input.Year() > 9999 {
		return errors.New("Iceberg timestamp is outside the TiDB date range")
	}
	value := types.NewTime(types.FromGoTime(input), tp, fsp)
	if err := value.Check(e.Ctx().GetSessionVars().StmtCtx.TypeCtx()); err != nil {
		return err
	}
	req.AppendTime(col, value)
	return nil
}

// icebergMetadataCountExec can return a count obtained by the Iceberg scan
// during Open. Delegate the ordinary path and resource ownership to the same
// aggregate, including its source Selection and Iceberg scan.
type icebergMetadataCountExec struct {
	exec.Executor
	scan    *icebergScanExec
	emitted bool
}

func (e *icebergMetadataCountExec) Open(ctx context.Context) error {
	e.emitted = false
	return e.Executor.Open(ctx)
}

func (e *icebergMetadataCountExec) Next(ctx context.Context, req *chunk.Chunk) error {
	if e.scan.metadataCount == nil {
		return e.Executor.Next(ctx, req)
	}
	req.Reset()
	if err := ctx.Err(); err != nil {
		return err
	}
	if !e.emitted {
		req.AppendInt64(0, *e.scan.metadataCount)
		e.emitted = true
	}
	return nil
}

func withIcebergMetadataCount(agg, child exec.Executor, plan *plannercore.PhysicalMemTable) exec.Executor {
	if plan == nil {
		return agg
	}
	if selection, ok := child.(*SelectionExec); ok {
		child = selection.AllChildren()[0]
	}
	scan, ok := child.(*icebergScanExec)
	if !ok || scan.plan != plan {
		return agg
	}
	scan.tryMetadataCount = true
	return &icebergMetadataCountExec{Executor: agg, scan: scan}
}

type icebergRuntimeStats struct {
	firstIO, planTime                  time.Duration
	plannedDataBytes                   int64
	readConcurrency                    int
	metadataCount                      bool
	files, opens, bytesRead, peakArrow int64
	runtimeRanges                      string
}

func (s *icebergRuntimeStats) String() string {
	info := fmt.Sprintf("iceberg: {first_io: %s, files: %d, opens: %d, read_bytes: %d, peak_arrow_bytes: %d, plan_time: %s, planned_data_bytes: %d, readers: %d",
		execdetails.FormatDuration(s.firstIO), s.files, s.opens, s.bytesRead, s.peakArrow, execdetails.FormatDuration(s.planTime), s.plannedDataBytes, s.readConcurrency)
	if s.metadataCount {
		info += ", metadata_count: true, data_files_opened: 0"
	}
	if s.runtimeRanges != "" {
		info += ", runtime_ranges: " + s.runtimeRanges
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
	s.readConcurrency = max(s.readConcurrency, n.readConcurrency)
	s.metadataCount = s.metadataCount && n.metadataCount
	s.files += n.files
	s.opens += n.opens
	s.bytesRead += n.bytesRead
	s.peakArrow = max(s.peakArrow, n.peakArrow)
	if n.runtimeRanges != "" {
		s.runtimeRanges = n.runtimeRanges
	}
}

func (s *icebergRuntimeStats) Clone() execdetails.RuntimeStats {
	cloned := *s
	return &cloned
}

func (*icebergRuntimeStats) Tp() int { return execdetails.TpIcebergRuntimeStats }
