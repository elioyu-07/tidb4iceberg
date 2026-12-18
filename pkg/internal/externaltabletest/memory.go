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

// Package externaltabletest provides a minimal reader for SQL integration tests.
package externaltabletest

import (
	"context"
	"errors"
	"sync/atomic"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/externaltable"
	"github.com/pingcap/tidb/pkg/externaltable/scanapi"
	"github.com/pingcap/tidb/pkg/meta/model"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/privilege"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
)

var ErrOpen = errors.New("memory reader open failure")
var ErrRead = errors.New("memory reader read failure")

// Catalog offers test.orders with two rows, one of which has a NULL label.
type Catalog struct {
	Bind, Opens, Reads, Closes, Active atomic.Int64
	Started                            chan struct{}
	FailOpen, FailRead                 bool
	IncompleteEvidence                 bool
	Source                             string
}

func (c *Catalog) Key(n scanapi.ReadName) string { return n.Namespace.L + "." + n.Table.L }

func (c *Catalog) BindCurrent(_ context.Context, n scanapi.ReadName) (scanapi.Binding, error) {
	c.Bind.Add(1)
	scope := privilege.ExternalNamespaceGrantDB("memory-test", c.Source, n.Namespace.L)
	grant := scanapi.Binding{PrivilegeDB: scope, PrivilegeKey: privilege.ExternalTableGrantKey(scope, "memory-orders")}
	if c.Key(n) != "test.orders" {
		grant.PrivilegeKey = ""
		return grant, errors.New("unknown memory table")
	}
	grant.Read = bound{owner: c}
	return grant, nil
}

type bound struct{ owner *Catalog }

func (bound) SourceName() string { return "memory" }

func (b bound) TableInfo() (*model.TableInfo, error) {
	return &model.TableInfo{ID: -307, Name: pmodel.NewCIStr("orders"), State: model.StatePublic, Columns: []*model.ColumnInfo{
		{ID: 1, Name: pmodel.NewCIStr("id"), FieldType: *types.NewFieldType(mysql.TypeLonglong), State: model.StatePublic},
		{ID: 2, Name: pmodel.NewCIStr("label"), Offset: 1, FieldType: *types.NewFieldType(mysql.TypeVarchar), State: model.StatePublic},
	}}, nil
}
func (b bound) NewScanPlanner(context.Context, bool) scanapi.Planner {
	if b.owner.IncompleteEvidence {
		return incompletePlanner{b}
	}
	return b
}

// incompletePlanner can interpret build keys, but provides no statistically
// useful proof and explicitly declines a metadata count.
type incompletePlanner struct{ bound }

func (incompletePlanner) EstimateExternalScan([]*model.ColumnInfo) *externaltable.ScanEstimate {
	return nil
}
func (incompletePlanner) MetadataCountCandidate(*expression.Schema, []*model.ColumnInfo, []expression.Expression) (string, bool) {
	return "", false
}
func (incompletePlanner) RuntimeJoinKeyKind(*expression.ScalarFunction, *types.FieldType, *types.FieldType, *model.ColumnInfo) (externaltable.JoinKeyKind, bool) {
	return externaltable.JoinKeyInt64, true
}
func (b bound) PlanFilters(scanapi.FilterOptions, *expression.Schema, []*types.FieldName, []expression.Expression) {
}
func (b bound) HasFilter() bool                         { return false }
func (b bound) ExplainScan(scanapi.ExplainInput) string { return "in-memory test rows" }
func (b bound) BuildScan() scanapi.BatchPlan            { return b }
func (b bound) NewReader(opts scanapi.ReadOptions) scanapi.Reader {
	return &reader{owner: b.owner, columns: opts.Columns}
}

type reader struct {
	owner   *Catalog
	columns []*model.ColumnInfo
	row     int
	active  bool
}

func (r *reader) Open(ctx context.Context) error {
	r.row, r.active = 0, true
	r.owner.Opens.Add(1)
	r.owner.Active.Add(1)
	if r.owner.FailOpen {
		return ErrOpen
	}
	return ctx.Err()
}

func (r *reader) Next(ctx context.Context, out *chunk.Chunk) error {
	out.Reset()
	r.owner.Reads.Add(1)
	if r.owner.FailRead {
		return ErrRead
	}
	if r.owner.Started != nil {
		close(r.owner.Started)
		<-ctx.Done()
		return ctx.Err()
	}
	if r.row == 2 {
		return nil
	}
	r.row++
	for i, col := range r.columns {
		switch col.ID {
		case 1:
			out.AppendInt64(i, int64(r.row))
		case 2:
			if r.row == 1 {
				out.AppendNull(i)
			} else {
				out.AppendString(i, "two")
			}
		default:
			return errors.New("unknown projected column")
		}
	}
	if len(r.columns) == 0 {
		out.SetNumVirtualRows(1)
	}
	return nil
}

func (r *reader) Close() error {
	if r.active {
		r.active = false
		r.owner.Active.Add(-1)
		r.owner.Closes.Add(1)
	}
	return nil
}
