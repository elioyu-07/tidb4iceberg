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
	require.Equal(t, "low estimated benefit", est.RuntimePruningFallback(fieldID, 500, 8, true))
	require.Empty(t, est.RuntimePruningFallback(fieldID, 500, 1, true))
	est.Files = 1
	require.Equal(t, "small candidate scan", est.RuntimePruningFallback(fieldID, 500, 8, true))
	require.Empty(t, est.RuntimePruningFallback(fieldID, 500, 8, false))
}
