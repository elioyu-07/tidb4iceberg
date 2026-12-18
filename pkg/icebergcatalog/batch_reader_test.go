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
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/pingcap/tidb/pkg/externaltable/scanapi"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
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
	ctx := context.Background()
	e := &batchReader{ordinals: []int{0, 1, 2, 3, 4},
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
	ctx := context.Background()
	e := &batchReader{ordinals: []int{0}, record: rec,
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

func TestIcebergAppendDate32(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer alloc.AssertSize(t, 0)
	builder := array.NewDate32Builder(alloc)
	defer builder.Release()
	schema := arrow.NewSchema([]arrow.Field{{Name: "d", Type: arrow.FixedWidthTypes.Date32, Nullable: true}}, nil)
	ft := []*types.FieldType{types.NewFieldType(mysql.TypeDate)}
	typeCtx := types.StrictContext.WithLocation(time.FixedZone("not UTC", -8*60*60))
	e := &batchReader{ordinals: []int{0}, opts: scanapi.ReadOptions{TypeContext: typeCtx},
		next: func() (arrow.RecordBatch, error, bool) { return nil, nil, false },
	}
	values := []arrow.Date32{-1 << 31, -719162, -25509, -1, -1, -1, 0, 11016, 20512, 2932896, 1<<31 - 1}
	valid := []bool{true, true, true, true, false, true, true, true, true, true, true}
	builder.AppendValues(values, valid)
	arr := builder.NewArray()
	defer arr.Release()
	record := array.NewRecordBatch(schema, []arrow.Array{arr}, int64(arr.Len()))
	defer record.Release()
	// Slice away the invalid sentinels. Next also splits the sliced Arrow
	// batch into multiple Chunks, including a null within a run of one day.
	e.record = record.NewSlice(1, int64(arr.Len()-1))
	defer func() { require.NoError(t, e.Close()) }()
	req := chunk.NewChunkWithCapacity(ft, 3)
	expected := chunk.NewChunkWithCapacity(ft, len(values))
	for i, day := range values[1 : len(values)-1] {
		if !valid[i+1] {
			expected.AppendNull(0)
			continue
		}
		require.NoError(t, e.appendTime(expected, 0, day.ToTime(), mysql.TypeDate, 0))
	}
	for offset := 0; offset < expected.NumRows(); {
		require.NoError(t, e.Next(context.Background(), req))
		require.Positive(t, req.NumRows())
		for i := 0; i < req.NumRows(); i++ {
			got, want := req.GetRow(i), expected.GetRow(offset+i)
			require.Equal(t, want.IsNull(0), got.IsNull(0))
			if !want.IsNull(0) {
				require.Equal(t, want.GetTime(0), got.GetTime(0))
			}
		}
		offset += req.NumRows()
	}
	for _, days := range [][]arrow.Date32{{-1 << 31}, {-719163}, {2932897}, {1<<31 - 1}} {
		builder.AppendValues(days, nil)
		invalid := builder.NewDate32Array()
		old := e.appendTime(req, 0, days[0].ToTime(), mysql.TypeDate, 0)
		got := e.appendDates(req.Column(0), invalid, 0, 1)
		invalid.Release()
		require.Error(t, old)
		require.EqualError(t, got, old.Error())
	}
}

func BenchmarkIcebergAppendDate32(b *testing.B) {
	builder := array.NewDate32Builder(memory.DefaultAllocator)
	defer builder.Release()
	const rows = 1024
	for _, tc := range []struct {
		name string
		step int
	}{
		{"repeated", 0}, {"different", 1},
	} {
		days := make([]arrow.Date32, rows)
		for i := range days {
			days[i] = arrow.Date32(20000 + tc.step*i)
		}
		builder.AppendValues(days, nil)
		dates := builder.NewDate32Array()
		for _, fast := range []bool{false, true} {
			path := "scalar"
			if fast {
				path = "batch"
			}
			b.Run(tc.name+"/"+path, func(b *testing.B) {
				req := chunk.NewChunkWithCapacity([]*types.FieldType{types.NewFieldType(mysql.TypeDate)}, rows)
				e := &batchReader{opts: scanapi.ReadOptions{TypeContext: types.StrictContext}}
				b.ReportAllocs()
				b.SetBytes(4 * rows)
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					req.Reset()
					if fast {
						if err := e.appendDates(req.Column(0), dates, 0, rows); err != nil {
							b.Fatal(err)
						}
						continue
					}
					for _, day := range days {
						if err := e.appendTime(req, 0, day.ToTime(), mysql.TypeDate, 0); err != nil {
							b.Fatal(err)
						}
					}
				}
			})
		}
		dates.Release()
	}
}
