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
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/stretchr/testify/require"
)

func TestIcebergAdaptivePrefetchEligibility(t *testing.T) {
	task := func(id int, mb int64) table.FileScanTask {
		size := mb << 20
		builder, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData,
			fmt.Sprintf("s3://warehouse/table/file%d.parquet", id), iceberg.ParquetFile, nil, nil, nil, 10, size)
		require.NoError(t, err)
		return table.FileScanTask{File: builder.Build(), Length: size}
	}
	original := []table.FileScanTask{task(0, 70), task(1, 18), task(2, 18), task(3, 18)}
	require.Equal(t, []int64{64 << 20, 18 << 20, 18 << 20, 18 << 20}, redistributableTaskWeights(original))
	require.Equal(t, []int{2, 2, 2, 2}, taskRecordBuffers(original, 8))
	require.Equal(t, []int64{40 << 20, 40 << 20}, redistributableTaskWeights([]table.FileScanTask{task(0, 40), task(1, 40)}))
	require.Equal(t, []int64{64 << 20, 18 << 20, 18 << 20, 18 << 20},
		adaptivePrefetchWeights(original, 1, 3, true))
	require.Nil(t, adaptivePrefetchWeights(original, 1, 3, false))
	require.Nil(t, adaptivePrefetchWeights(original, 1, 1, true))
	require.Nil(t, adaptivePrefetchWeights([]table.FileScanTask{task(0, 40), task(1, 40)}, 1, 2, true))

	partial := append([]table.FileScanTask(nil), original...)
	partial[0].Length--
	require.Nil(t, adaptivePrefetchWeights(partial, 1, 3, true))
	require.Nil(t, redistributableTaskWeights(partial))
	partial[0] = original[0]
	partial[0].DeleteFiles = []iceberg.DataFile{task(10, 1).File}
	require.Nil(t, adaptivePrefetchWeights(partial, 1, 3, true))
	require.Nil(t, redistributableTaskWeights(partial))
	partial[0].DeleteFiles = nil
	partial[0].EqualityDeleteFiles = []iceberg.DataFile{task(10, 1).File}
	require.Nil(t, adaptivePrefetchWeights(partial, 1, 3, true))
	require.Nil(t, redistributableTaskWeights(partial))
	partial[0] = original[1]
	require.Nil(t, adaptivePrefetchWeights(partial, 1, 3, true))
	require.Nil(t, redistributableTaskWeights(partial))
}

func TestIcebergRecordBufferArithmetic(t *testing.T) {
	builder, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData,
		"large.parquet", iceberg.ParquetFile, nil, nil, nil, math.MaxInt64, 128)
	require.NoError(t, err)
	tasks := []table.FileScanTask{{File: builder.Build(), Length: 128}}
	require.Equal(t, []int{1024}, taskRecordBuffers(tasks, 1))
	require.Equal(t, []int{1024}, taskRecordBuffers(tasks, 5000))
	require.Equal(t, []int{0}, taskRecordBuffers(tasks, 0))
}

func TestIcebergAutomaticReadTarget(t *testing.T) {
	makeTasks := func(n int, size int64) []table.FileScanTask {
		tasks := make([]table.FileScanTask, n)
		for i := range tasks {
			builder, err := iceberg.NewDataFileBuilder(*iceberg.UnpartitionedSpec, iceberg.EntryContentData,
				fmt.Sprintf("s3://warehouse/table/part%d.parquet", i), iceberg.ParquetFile, nil, nil, nil, 10, size)
			require.NoError(t, err)
			tasks[i] = table.FileScanTask{File: builder.Build(), Length: size}
		}
		return tasks
	}
	const base = 2
	const weight = 16 << 20
	require.Equal(t, 2, automaticReadTarget(makeTasks(8, weight), true, base, 8))
	require.Equal(t, 3, automaticReadTarget(makeTasks(12, weight), true, base, 8))
	large := makeTasks(24, weight)
	require.Equal(t, 4, automaticReadTarget(large, true, base, 8))
	require.Equal(t, 3, automaticReadTarget(large, true, base, 3))
	require.Equal(t, 2, automaticReadTarget(large, false, base, 8))
	require.Equal(t, 2, automaticReadTarget(large[:2], true, base, 8))
	require.Equal(t, 4, automaticReadTarget(makeTasks(12, math.MaxInt64), true, base, 8), "weight addition must saturate")
	large[len(large)-1].Length--
	require.Equal(t, 2, automaticReadTarget(large, true, base, 8))
	large[len(large)-1].Length++
	large[len(large)-1].DeleteFiles = []iceberg.DataFile{large[0].File}
	require.Equal(t, 2, automaticReadTarget(large, true, base, 8))
}

func prefetchTestRecord(mem memory.Allocator, n int64) arrow.RecordBatch {
	builder := array.NewInt64Builder(mem)
	defer builder.Release()
	builder.Append(n)
	value := builder.NewArray()
	defer value.Release()
	return array.NewRecordBatch(arrow.NewSchema([]arrow.Field{{Name: "n", Type: arrow.PrimitiveTypes.Int64}}, nil),
		[]arrow.Array{value}, 1)
}

func TestIcebergAdaptivePrefetchBoundsAndOrder(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	ctx, fail := context.WithCancelCause(ctx)
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	var active atomic.Int32
	var admitted []int32
	stats := &ScanStats{}
	stream := prefetchedRecords(ctx, fail, []int64{64 << 20, 20 << 20, 20 << 20, 20 << 20, 20 << 20}, nil, 4,
		func(bool) func() {
			active.Add(1)
			return func() { active.Add(-1) }
		}, func(i int) (iter.Seq2[arrow.RecordBatch, error], error) {
			return func(yield func(arrow.RecordBatch, error) bool) {
				yield(prefetchTestRecord(mem, int64(i)), nil)
			}, nil
		}, stats)
	var rows []int64
	for b, err := range stream {
		require.NoError(t, err)
		rows = append(rows, b.Column(0).(*array.Int64).Value(0))
		admitted = append(admitted, active.Load())
		b.Release()
	}
	require.Equal(t, []int64{0, 1, 2, 3, 4}, rows)
	require.Equal(t, []int32{1, 3, 3, 2, 1}, admitted)
	require.Equal(t, 3, stats.ReadConcurrency)
	require.Equal(t, int64(64<<20), stats.PeakPrefetchBytes)
	require.Zero(t, active.Load())
}

func TestIcebergAdaptivePrefetchStopAndError(t *testing.T) {
	for _, mode := range []string{"limit", "last_task_error", "sibling_error"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			ctx, fail := context.WithCancelCause(ctx)
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			var active atomic.Int32
			expectedErr := errors.New("failed to read Parquet")
			slots := &scanReaderBudget{}
			started := make(chan struct{}, 2)
			weights := []int64{1, 1}
			if mode == "last_task_error" {
				weights = weights[:1]
			}
			stream := prefetchedRecords(ctx, fail, weights, nil, 2, func(progress bool) func() {
				put := slots.tryReserveOne(2, progress)
				if put == nil {
					return nil
				}
				active.Add(1)
				return func() {
					active.Add(-1)
					put()
				}
			}, func(i int) (iter.Seq2[arrow.RecordBatch, error], error) {
				if mode == "last_task_error" || mode == "sibling_error" && i == 1 {
					return nil, expectedErr
				}
				return func(yield func(arrow.RecordBatch, error) bool) {
					started <- struct{}{}
					if mode == "sibling_error" {
						<-ctx.Done()
						return
					}
					for range 2 {
						if !yield(prefetchTestRecord(mem, int64(i)), nil) {
							return
						}
					}
				}, nil
			}, nil)
			n := 0
			var gotErr error
			for b, err := range stream {
				if err != nil {
					gotErr = err
					break
				}
				b.Release()
				n++
				if mode == "limit" {
					// Ensure both producers have entered an iterator
					// before we close without consuming the second.
					for range 2 {
						select {
						case <-started:
						case <-ctx.Done():
							t.Fatal(context.Cause(ctx))
						}
					}
					break
				}
			}
			if mode == "limit" {
				require.NoError(t, gotErr)
				require.Equal(t, 1, n)
			} else {
				require.ErrorIs(t, gotErr, expectedErr)
				require.Zero(t, n)
			}
			require.Zero(t, active.Load())
			require.Zero(t, slots.active)
		})
	}
}

func TestIcebergAdaptivePrefetchReaderAllowance(t *testing.T) {
	b := &scanReaderBudget{}
	one := b.tryReserveOne(1, true)
	require.NotNil(t, one)
	require.Nil(t, b.tryReserveOne(1, false))
	progress := b.tryReserveOne(1, true)
	require.NotNil(t, progress)
	require.Equal(t, 2, b.active)
	progress()
	require.Nil(t, b.tryReserveOne(1, false))
	one()
	refill := b.tryReserveOne(1, false)
	require.NotNil(t, refill)
	refill()
	require.Zero(t, b.active)
}

func TestIcebergBufferedPrefetchOrderAndEarlyClose(t *testing.T) {
	for _, stop := range []bool{false, true} {
		t.Run(fmt.Sprint(stop), func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			slots := &scanReaderBudget{}
			lease := slots.lease(4, 4)
			defer lease.close()
			var produced atomic.Int32
			ready := make(chan struct{})
			stream := prefetchedRecords(ctx, cancel, []int64{1, 1, 1, 1}, []int{16, 16, 16, 16}, 4,
				lease.reserve, func(i int) (iter.Seq2[arrow.RecordBatch, error], error) {
					return func(yield func(arrow.RecordBatch, error) bool) {
						for j := range 4 {
							if !yield(prefetchTestRecord(mem, int64(i*4+j)), nil) {
								return
							}
							if produced.Add(1) == 16 {
								close(ready)
							}
						}
					}, nil
				}, nil)
			n := 0
			for record, err := range stream {
				require.NoError(t, err)
				require.Equal(t, int64(n), record.Column(0).(*array.Int64).Value(0))
				record.Release()
				n++
				if stop {
					select {
					case <-ready:
					case <-time.After(5 * time.Second):
						t.Fatal("buffered producers stalled")
					}
					break
				}
			}
			require.Zero(t, slots.active)
			if stop {
				require.Equal(t, 1, n)
			} else {
				require.Equal(t, 16, n)
			}
		})
	}
}
