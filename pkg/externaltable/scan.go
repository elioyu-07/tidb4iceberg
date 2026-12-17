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

// Package externaltable contains the scan evidence shared between the optimizer
// and external table readers.
package externaltable

import "time"

// ScanEstimate describes the candidates before row deletes and residual SQL
// filters. Bytes and Rows cover distinct data files. ScanBytes covers the
// planned ranges and excludes any projected-column discount.
type ScanEstimate struct {
	Rows, Bytes, Files int64
	Tasks, ScanBytes   int64
	FromFiles          bool
	Fallback           string
	PartitionNDV       map[int64]int64
	IntegerNDVUpper    map[int64]int64
	AllNonNull         map[int64]bool
	FilterCoversFiles  bool
	Pruning            RuntimePruningEstimator
	RequestCostLabel   string
}

// RuntimePruningEstimator supplies provider-specific coverage bounds and
// waiting costs for a complete set of build keys.
type RuntimePruningEstimator interface {
	RuntimePruningFallback(fieldID int64, buildRows, buildNDV float64, reliable bool) string
	RuntimePruningSavings(fieldID int64, buildRows, buildNDV float64, reliable bool) RuntimePruningEstimate
}

// RuntimePruningEstimate describes the reduction in reads and file opens,
// and the cost of waiting for the build side in equivalent scan bytes.
type RuntimePruningEstimate struct {
	ByteFraction, FilesSaved, WaitBytes float64
}

// CostByteFraction caps the discount used by physical plan costing.
func (e RuntimePruningEstimate) CostByteFraction() float64 {
	return min(.75, e.ByteFraction)
}

// NetBytes ranks keys by the estimated scan work saved after the build wait.
func (e RuntimePruningEstimate) NetBytes(scanBytes int64) float64 {
	return max(0, float64(scanBytes)*e.ByteFraction-e.WaitBytes)
}

// JoinKeyKind identifies the representation a scan accepts for build keys.
type JoinKeyKind uint8

const (
	JoinKeyInt32 JoinKeyKind = iota + 1
	JoinKeyInt64
	JoinKeyString
	JoinKeyDate
	JoinKeyTimestamp
	JoinKeyTimestampWithZone
)

// JoinFilter identifies the chosen equality and the external field it bounds.
type JoinFilter struct {
	JoinID    int
	KeyIndex  int
	FieldID   int64
	FieldName string
	KeyKind   JoinKeyKind
	Fallback  string
}

// BuildKey represents a supported SQL equality key. Its encoding is fixed by
// the consumer for the lifetime of the join (integer, microseconds, or text).
type BuildKey struct {
	Number int64
	Text   string
}

// BuildKeyResult is published once in the probe goroutine. Only a complete
// result (no fallback) can be used to exclude probe data.
type BuildKeyResult struct {
	Keys      map[BuildKey]struct{}
	Fallback  string
	Wait      time.Duration
	Projected bool
}
