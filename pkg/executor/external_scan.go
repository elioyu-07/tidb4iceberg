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

	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/externaltable/scanapi"
	"github.com/pingcap/tidb/pkg/parser/auth"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/privilege"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/dbterror/exeerrors"
	"github.com/pingcap/tidb/pkg/util/execdetails"
	"github.com/pingcap/tidb/pkg/util/memory"
)

type externalScanExec struct {
	exec.BaseExecutor
	plan       *plannercore.PhysicalMemTable
	reader     scanapi.Reader
	cancel     context.CancelFunc
	memTracker *memory.Tracker
}

func (b *executorBuilder) buildExternalScan(plan *plannercore.PhysicalMemTable) exec.Executor {
	planner := plan.ExternalScanPlanner()
	if planner == nil {
		b.err = fmt.Errorf("external scan binding %T has no planner", plan.ExternalRead)
		return nil
	}
	e := &externalScanExec{BaseExecutor: exec.NewBaseExecutor(b.sctx, plan.Schema(), plan.ID()), plan: plan}
	vars := b.sctx.GetSessionVars()
	stmt := vars.StmtCtx
	scan := planner.BuildScan()
	if scan == nil {
		b.err = fmt.Errorf("external scan binding %T returned no scan plan", plan.ExternalRead)
		return nil
	}
	opts := scanapi.ReadOptions{
		Columns: plan.Columns, BatchSize: e.MaxChunkSize(), Location: vars.Location(), TypeContext: stmt.TypeCtx(),
		JoinFilter: plan.ExternalJoinFilter, DisableRuntimePruning: vars.DisableIcebergDynamicPruning,
		ProfileRowGroups: stmt.InExplainAnalyzeStmt,
	}
	opts.TrackBytes = func(bytes int64) {
		if e.memTracker != nil {
			e.memTracker.ReplaceBytesUsed(bytes)
		}
	}
	if coll := stmt.RuntimeStatsColl; coll != nil {
		opts.PublishStats = func(stats execdetails.RuntimeStats) { coll.RegisterStats(e.ID(), stats) }
	}
	e.reader = scan.NewReader(opts)
	if e.reader == nil {
		b.err = fmt.Errorf("external scan binding %T returned no reader", plan.ExternalRead)
		return nil
	}
	return e
}

func (e *externalScanExec) Open(ctx context.Context) error {
	vars := e.Ctx().GetSessionVars()
	target := e.plan.ExternalPrivilege
	pm := privilege.GetPrivilegeManager(e.Ctx())
	if pm != nil && !pm.RequestExternalTableSelect(vars.ActiveRoles, target.Database, e.plan.Table.Name.O, target.Key) {
		user, host := auth.GetUserAndHostName(vars.User)
		return exeerrors.ErrTableaccessDenied.GenWithStackByArgs("SELECT", user, host, e.plan.Table.Name.O)
	}
	ctx, e.cancel = context.WithCancel(ctx)
	if tracker := vars.StmtCtx.MemTracker; tracker != nil {
		e.memTracker = memory.NewTracker(e.ID(), -1)
		e.memTracker.AttachTo(tracker)
	}
	if err := e.reader.Open(ctx); err != nil {
		if closeErr := e.Close(); closeErr != nil {
			return errors.Join(err, closeErr)
		}
		return err
	}
	return nil
}

func (e *externalScanExec) Next(ctx context.Context, req *chunk.Chunk) error {
	req.Reset()
	if err := ctx.Err(); err != nil {
		e.cancel()
		return err
	}
	stop := context.AfterFunc(ctx, e.cancel)
	defer stop()
	return e.reader.Next(ctx, req)
}

func (e *externalScanExec) Close() error {
	if e.cancel == nil {
		return nil
	}
	e.cancel()
	e.cancel = nil
	if e.memTracker != nil {
		defer func() {
			e.memTracker.Detach()
			e.memTracker = nil
		}()
	}
	return e.reader.Close()
}

func (e *externalScanExec) attachBuildKeys(joinID int, columns []int, receiver buildKeyFilterReceiver) {
	f := e.plan.ExternalJoinFilter
	if f == nil || f.JoinID != joinID || f.Fallback != "" || e.Ctx().GetSessionVars().DisableIcebergDynamicPruning {
		return
	}
	pruner, ok := e.reader.(scanapi.RuntimePruner)
	if !ok {
		return
	}
	receiver.SetBuildKeyFilter(columns[f.KeyIndex], pruner.EncodeBuildKey, pruner.ApplyBuildKeys)
	if reset, add := pruner.BuildKeyProjection(); add != nil {
		receiver.SetBuildKeyProjection(reset, add)
	}
}

func (e *externalScanExec) enableMetadataCountFor(plan *plannercore.PhysicalMemTable) bool {
	if e.plan != plan {
		return false
	}
	counter, ok := e.reader.(scanapi.MetadataCounter)
	if ok {
		counter.EnableMetadataCount()
	}
	return ok
}

func (e *externalScanExec) enableMetadataAggregateFor(plan *plannercore.PhysicalMemTable, function string, fieldID int64) bool {
	if e.plan != plan {
		return false
	}
	aggregator, ok := e.reader.(scanapi.MetadataAggregator)
	if ok {
		aggregator.EnableMetadataAggregate(scanapi.MetadataAggregate{Function: function, FieldID: fieldID})
	}
	return ok
}

func (e *externalScanExec) metadataRowCount() (int64, bool) {
	return e.reader.(scanapi.MetadataCounter).MetadataRowCount()
}

func (e *externalScanExec) metadataAggregateValue() (types.Datum, bool) {
	return e.reader.(scanapi.MetadataAggregator).MetadataAggregateValue()
}
