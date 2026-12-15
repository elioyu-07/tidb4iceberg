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
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/pingcap/tidb/pkg/executor/internal/exec"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
)

func TestIcebergAppendBatch(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer alloc.AssertSize(t, 0)
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "s", Type: arrow.BinaryTypes.String},
		{Name: "large", Type: arrow.BinaryTypes.LargeString},
		{Name: "nullable", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "fallback", Type: arrow.PrimitiveTypes.Int32},
	}, nil)
	builder := array.NewRecordBuilder(alloc, schema)
	defer builder.Release()
	makeRecord := func(ids []int64, values []string, valid []bool) arrow.RecordBatch {
		builder.Field(0).(*array.Int64Builder).AppendValues(ids, nil)
		builder.Field(1).(*array.StringBuilder).AppendValues(values, nil)
		builder.Field(2).(*array.LargeStringBuilder).AppendValues(values, nil)
		builder.Field(3).(*array.StringBuilder).AppendValues(values, valid)
		for _, id := range ids {
			builder.Field(4).(*array.Int32Builder).Append(int32(id))
		}
		return builder.NewRecordBatch()
	}
	first := makeRecord([]int64{0, -7, 2, 3, 4, 9}, []string{"prefix", "", "雪", "a\x00b", "tail", "suffix"},
		[]bool{true, true, false, true, true, true})
	sliced := first.NewSlice(1, 5)
	first.Release()
	second := makeRecord([]int64{10, 11}, []string{"second", ""}, []bool{false, true})
	empty := second.NewSlice(0, 0)
	records := []arrow.RecordBatch{empty, sliced, second}
	ctx, cancel := context.WithCancel(context.Background())
	e := &icebergScanExec{BaseExecutor: exec.NewBaseExecutor(mock.NewContext(), nil, 0), cancel: cancel, ordinals: []int{0, 1, 2, 3, 4},
		next: func() (arrow.RecordBatch, error, bool) {
			if len(records) == 0 {
				return nil, nil, false
			}
			r := records[0]
			records = records[1:]
			return r, nil, true
		},
	}
	defer func() {
		require.NoError(t, e.Close())
		for _, r := range records {
			r.Release()
		}
	}()
	ft := []*types.FieldType{types.NewFieldType(mysql.TypeLonglong), types.NewFieldType(mysql.TypeVarchar),
		types.NewFieldType(mysql.TypeVarchar), types.NewFieldType(mysql.TypeVarchar), types.NewFieldType(mysql.TypeLong)}
	req := chunk.NewChunkWithCapacity(ft, 4).SetRequiredRows(3, 4)
	require.NoError(t, e.Next(ctx, req))
	require.Equal(t, 3, req.NumRows())
	require.Equal(t, []int64{-7, 2, 3}, req.Column(0).Int64s())
	for _, col := range []int{1, 2} {
		require.Equal(t, "", req.GetRow(0).GetString(col))
		require.Equal(t, "雪", req.GetRow(1).GetString(col))
		require.Equal(t, "a\x00b", req.GetRow(2).GetString(col))
	}
	require.True(t, req.GetRow(1).IsNull(3))
	require.False(t, req.GetRow(0).IsNull(3))
	require.Equal(t, []int64{-7, 2, 3}, req.Column(4).Int64s())
	require.NoError(t, e.Next(ctx, req))
	require.Equal(t, 3, req.NumRows())
	require.Equal(t, []int64{4, 10, 11}, req.Column(0).Int64s())
	require.Nil(t, e.record)
	// Both Arrow batches have been released. The Chunk still owns its output.
	for _, col := range []int{1, 2} {
		require.Equal(t, "tail", req.GetRow(0).GetString(col))
		require.Equal(t, "second", req.GetRow(1).GetString(col))
		require.Equal(t, "", req.GetRow(2).GetString(col))
	}
	require.True(t, req.GetRow(1).IsNull(3))
	require.False(t, req.GetRow(2).IsNull(3))
	require.NoError(t, e.Next(ctx, req))
	require.Zero(t, req.NumRows())
}

func TestIcebergBatchEarlyClose(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer alloc.AssertSize(t, 0)
	builder := array.NewInt64Builder(alloc)
	defer builder.Release()
	builder.AppendValues([]int64{42, 43, 44}, nil)
	a := builder.NewArray()
	schema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}}, nil)
	rec := array.NewRecordBatch(schema, []arrow.Array{a}, 3)
	a.Release()
	ctx, cancel := context.WithCancel(context.Background())
	e := &icebergScanExec{BaseExecutor: exec.NewBaseExecutor(mock.NewContext(), nil, 0), cancel: cancel, ordinals: []int{0}, record: rec,
		next: func() (arrow.RecordBatch, error, bool) {
			t.Fatal("LIMIT should not pull another batch")
			return nil, nil, false
		}}
	defer func() { require.NoError(t, e.Close()) }()
	req := chunk.NewChunkWithCapacity([]*types.FieldType{types.NewFieldType(mysql.TypeLonglong)}, 4).SetRequiredRows(1, 4)
	require.NoError(t, e.Next(ctx, req))
	require.Equal(t, 1, req.NumRows())
	require.Equal(t, 1, e.row)
	require.NoError(t, e.Close())
	require.EqualValues(t, 42, req.GetRow(0).GetInt64(0))
}
