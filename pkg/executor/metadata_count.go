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

	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/util/chunk"
)

type metadataCountSource interface {
	enableMetadataCountFor(*plannercore.PhysicalMemTable) bool
	metadataRowCount() (int64, bool)
}

// metadataCountExec can return a count offered when the scan opens. The
// aggregate still owns its child lifecycle and executes the ordinary fallback.
type metadataCountExec struct {
	exec.Executor
	source  metadataCountSource
	emitted bool
}

func (e *metadataCountExec) Open(ctx context.Context) error {
	e.emitted = false
	return e.Executor.Open(ctx)
}

func (e *metadataCountExec) Next(ctx context.Context, req *chunk.Chunk) error {
	count, ok := e.source.metadataRowCount()
	if !ok {
		return e.Executor.Next(ctx, req)
	}
	req.Reset()
	if err := ctx.Err(); err != nil {
		return err
	}
	if !e.emitted {
		req.AppendInt64(0, count)
		e.emitted = true
	}
	return nil
}

func withMetadataCount(agg, child exec.Executor, plan *plannercore.PhysicalMemTable) exec.Executor {
	if plan == nil {
		return agg
	}
	if selection, ok := child.(*SelectionExec); ok {
		child = selection.AllChildren()[0]
	}
	source, ok := child.(metadataCountSource)
	if !ok || !source.enableMetadataCountFor(plan) {
		return agg
	}
	return &metadataCountExec{Executor: agg, source: source}
}
