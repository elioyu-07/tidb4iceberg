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
	"github.com/pingcap/tidb/pkg/executor/sortexec"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
)

type metadataAggregateSource interface {
	enableMetadataAggregateFor(*plannercore.PhysicalMemTable, string, int64) bool
	metadataAggregateValue() (types.Datum, bool)
}

type metadataAggregateExec struct {
	exec.Executor
	source  metadataAggregateSource
	emitted bool
}

func (e *metadataAggregateExec) Open(ctx context.Context) error {
	e.emitted = false
	return e.Executor.Open(ctx)
}

func (e *metadataAggregateExec) Next(ctx context.Context, req *chunk.Chunk) error {
	value, ok := e.source.metadataAggregateValue()
	if !ok {
		return e.Executor.Next(ctx, req)
	}
	req.Reset()
	if err := ctx.Err(); err != nil {
		return err
	}
	if !e.emitted {
		req.AppendDatum(0, &value)
		e.emitted = true
	}
	return nil
}

func withMetadataAggregate(agg, child exec.Executor, plan *plannercore.PhysicalMemTable, function string, fieldID int64) exec.Executor {
	if plan == nil {
		return agg
	}
	for {
		switch node := child.(type) {
		case *SelectionExec:
			child = node.AllChildren()[0]
		case *LimitExec:
			child = node.AllChildren()[0]
		case *sortexec.TopNExec:
			child = node.AllChildren()[0]
		default:
			goto unwrapped
		}
	}

unwrapped:
	source, ok := child.(metadataAggregateSource)
	if !ok || !source.enableMetadataAggregateFor(plan, function, fieldID) {
		return agg
	}
	return &metadataAggregateExec{Executor: agg, source: source}
}
