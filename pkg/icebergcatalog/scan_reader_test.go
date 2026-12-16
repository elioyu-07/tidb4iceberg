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
	"math"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"

	"github.com/stretchr/testify/require"
)

func TestIcebergScanReaderBudget(t *testing.T) {
	var budget scanReaderBudget
	single, releaseSingle := budget.reserve(1, 4)
	require.Equal(t, 1, single)

	parallel, releaseParallel := budget.reserve(4, 4)
	require.Equal(t, 3, parallel)

	// A scan must make progress while other scans hold the allowance.
	fallback, releaseFallback := budget.reserve(4, 4)
	require.Equal(t, 1, fallback)

	// Ending the stream and subsequently closing it must return the slots once.
	releaseParallel()
	releaseParallel()
	next, releaseNext := budget.reserve(8, 4)
	require.Equal(t, 2, next)

	releaseNext()
	releaseFallback()
	releaseSingle()
	reused, releaseReused := budget.reserve(8, 4)
	defer releaseReused()
	require.Equal(t, 4, reused)
}

func TestIcebergRuntimePartitionProjection(t *testing.T) {
	const fieldID = 1000
	for _, tc := range []struct {
		transform iceberg.Transform
		typ       iceberg.Type
		key       iceberg.Literal
		expected  any
	}{
		{iceberg.BucketTransform{NumBuckets: 8}, iceberg.Int32Type{}, iceberg.NewLiteral(int32(8)), int32(7)},
		{iceberg.TruncateTransform{Width: 10}, iceberg.Int32Type{}, iceberg.NewLiteral(int32(math.MinInt32)), int32(2147483646)},
		{iceberg.TruncateTransform{Width: 10}, iceberg.Int64Type{}, iceberg.NewLiteral(int64(math.MinInt64)), int64(9223372036854775806)},
		{iceberg.TruncateTransform{Width: 2}, iceberg.StringType{}, iceberg.NewLiteral("中𠮷x"), "中𠮷"},
		{iceberg.YearTransform{}, iceberg.DateType{}, iceberg.NewLiteral(iceberg.Date(-1)), int32(-1)},
		{iceberg.MonthTransform{}, iceberg.DateType{}, iceberg.NewLiteral(iceberg.Date(-1)), int32(-1)},
		{iceberg.DayTransform{}, iceberg.DateType{}, iceberg.NewLiteral(iceberg.Date(-1)), iceberg.Date(-1)},
		{iceberg.HourTransform{}, iceberg.TimestampTzType{}, iceberg.NewLiteral(iceberg.Timestamp(-1)), int32(-1)},
	} {
		field := iceberg.PartitionField{FieldID: fieldID, SourceIDs: []int{1}, Transform: tc.transform}
		ops := 4
		projected, budgetHit := projectRuntimeSpec(field, []iceberg.Type{tc.typ}, []iceberg.Literal{tc.key}, 1, &ops)
		require.False(t, budgetHit)
		require.NotNil(t, projected)
		want, ok := projected.normalize(tc.expected)
		require.True(t, ok)
		require.Contains(t, projected.values, want, tc.transform.String())
	}
	ops := 4
	field := iceberg.PartitionField{FieldID: fieldID, SourceIDs: []int{1}, Transform: iceberg.TruncateTransform{Width: 10}}
	projected, budgetHit := projectRuntimeSpec(field, []iceberg.Type{iceberg.Int64Type{}, iceberg.Int32Type{}},
		[]iceberg.Literal{iceberg.NewLiteral(int64(math.MinInt32))}, 2, &ops)
	require.False(t, budgetHit)
	require.Contains(t, projected.values, runtimePartitionValue{number: 2147483646})
	require.Contains(t, projected.values, runtimePartitionValue{number: -2147483650})
	projected, budgetHit = projectRuntimeSpec(field, []iceberg.Type{iceberg.Int64Type{}, iceberg.Int32Type{}},
		[]iceberg.Literal{iceberg.NewLiteral(int64(math.MinInt32))}, 1, &ops)
	require.True(t, budgetHit)
	require.Nil(t, projected)
}

func TestIcebergJoinCostFallback(t *testing.T) {
	const fieldID = 20
	est := &ScanEstimate{Files: 8, Bytes: 32 << 10, PartitionNDV: map[int64]int64{fieldID: 8}}
	require.Equal(t, "high estimated partition coverage", est.RuntimePruningFallback(fieldID, 500, 8, true))
	require.Empty(t, est.RuntimePruningFallback(fieldID, 500, 1, true))
	est.Files = 1
	require.Equal(t, "small candidate scan", est.RuntimePruningFallback(fieldID, 500, 8, true))
	require.Empty(t, est.RuntimePruningFallback(fieldID, 500, 8, false))
}

func TestIcebergSplitScanEstimate(t *testing.T) {
	const mib = int64(1 << 20)
	newFile := func(name string, rows, size int64) iceberg.DataFile {
		b, err := iceberg.NewDataFileBuilder(iceberg.NewPartitionSpec(), iceberg.EntryContentData,
			name, iceberg.ParquetFile, nil, nil, nil, rows, size)
		require.NoError(t, err)
		return b.Build()
	}
	f := newFile("first.parquet", 1000000, 128*mib)
	tasks := make([]table.FileScanTask, 4)
	for i := range tasks {
		tasks[i] = table.FileScanTask{File: f, Start: int64(i) * 32 * mib, Length: 32 * mib}
	}
	require.Equal(t, &ScanEstimate{Rows: 1000000, Bytes: 128 * mib, Files: 1, Tasks: 4, ScanBytes: 128 * mib, FromFiles: true}, summarizeIcebergTasks(tasks))
	require.Equal(t, &ScanEstimate{Rows: 1000000, Bytes: 128 * mib, Files: 1, Tasks: 2, ScanBytes: 64 * mib, FromFiles: true}, summarizeIcebergTasks(tasks[2:]))
	g := newFile("second.parquet", 2000, 8*mib)
	tasks = append(tasks, table.FileScanTask{File: g, Length: 8 * mib})
	require.Equal(t, &ScanEstimate{Rows: 1002000, Bytes: 136 * mib, Files: 2, Tasks: 5, ScanBytes: 136 * mib, FromFiles: true}, summarizeIcebergTasks(tasks))
}

func TestIcebergIntegerDistinctUpper(t *testing.T) {
	const id = 1
	typ := iceberg.Int64Type{}
	raw := func(n int64) []byte {
		b, err := iceberg.NewLiteral(n).MarshalBinary()
		require.NoError(t, err)
		return b
	}
	file := func(path string, lo, hi int64, missing, allNull bool) table.FileScanTask {
		b, err := iceberg.NewDataFileBuilder(iceberg.NewPartitionSpec(), iceberg.EntryContentData, path, iceberg.ParquetFile, nil, nil, nil, 100, 128)
		require.NoError(t, err)
		if allNull {
			b.NullValueCounts(map[int]int64{id: 100})
		} else if !missing {
			b.LowerBoundValues(map[int][]byte{id: raw(lo)}).UpperBoundValues(map[int][]byte{id: raw(hi)})
		}
		return table.FileScanTask{File: b.Build(), Length: 128}
	}
	fields := map[int64]iceberg.Type{id: typ}
	a := file("a", -5, 5, false, false)
	b := file("b", 0, 10, false, false)
	n := file("n", 0, 0, false, true)
	require.Equal(t, map[int64]int64{id: 16}, estimateIntegerNDV([]table.FileScanTask{a, a, b, n}, fields, 300))
	require.Empty(t, estimateIntegerNDV([]table.FileScanTask{a, file("unknown", 0, 0, true, false)}, fields, 200))
	require.Equal(t, map[int64]int64{id: 100}, estimateIntegerNDV([]table.FileScanTask{file("wide", math.MinInt64, math.MaxInt64, false, false)}, fields, 100))
}

func TestIcebergRuntimePruningSavings(t *testing.T) {
	const id = 1
	s := &ScanEstimate{FromFiles: true, Bytes: 10000, ScanBytes: 10000, Files: 8,
		PartitionNDV: map[int64]int64{id: 4}, MaxIdentityPartitionBytes: map[int64]int64{id: 2500}, MaxIdentityPartitionFiles: map[int64]int64{id: 2}}
	ratio, files, wait := s.RuntimePruningSavings(id, 2, 1, true)
	require.Equal(t, .75, ratio)
	require.EqualValues(t, 6, files)
	require.EqualValues(t, 320, wait)
	ratio, _, _ = s.RuntimePruningSavings(id, 4, 4, true)
	require.Zero(t, ratio)
	ratio, _, _ = s.RuntimePruningSavings(id, 2, 1, false)
	require.Zero(t, ratio)
	s.MaxIdentityPartitionBytes[id] = 9500
	ratio, _, _ = s.RuntimePruningSavings(id, 2, 1, true)
	require.Zero(t, ratio)
}

func TestIcebergFooterCacheIsolationAndBudget(t *testing.T) {
	cache := &parquetFooterCache{maxBytes: 1024, maxEntries: 2}
	key := parquetFooterKey{scope: "catalog-a", endpoint: "s3-a", location: "s3://b/a/f.parquet", validator: "etag-a", size: 42, offset: 34, length: 8}
	original := []byte("0000PAR1")
	cache.put(key, original)
	original[0] = 'x'
	got, ok := cache.get(key)
	require.True(t, ok)
	require.Equal(t, []byte("0000PAR1"), got)
	for _, change := range []func(*parquetFooterKey){
		func(k *parquetFooterKey) { k.scope = "catalog-b" }, func(k *parquetFooterKey) { k.endpoint = "s3-b" },
		func(k *parquetFooterKey) { k.validator = "etag-b" }, func(k *parquetFooterKey) { k.version = "v2" },
		func(k *parquetFooterKey) { k.validator = "" },
	} {
		other := key
		change(&other)
		_, ok = cache.get(other)
		require.False(t, ok)
	}
	for i := 0; i < 8; i++ {
		other := key
		other.offset = int64(i)
		cache.put(other, []byte("0000PAR1"))
	}
	require.LessOrEqual(t, cache.bytes, 1024)
	require.LessOrEqual(t, len(cache.entries), 2)
	_, ok = cache.get(key)
	require.False(t, ok)
}
