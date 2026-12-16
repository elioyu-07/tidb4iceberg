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

	"github.com/apache/iceberg-go"
)

// RuntimeBucketProjection collects a complete bounded set of integer buckets
// per partition spec. Specs without a compatible bucket field stay eligible.
type RuntimeBucketProjection struct {
	fieldID int
	narrow  bool
	buckets map[int32]runtimeBucketSpec
	filters map[int32]*runtimeSpecFilter
	values  int
	ops     int
}

type runtimeBucketSpec struct {
	fieldID   int
	transform iceberg.BucketTransform
}

// NewRuntimeBucketProjection is used after the exact raw JOIN key set fills.
// A physical type change could change how a historical key is hashed.
func (s *ScanSource) NewRuntimeBucketProjection(fieldID int) *RuntimeBucketProjection {
	typ := s.StableIntegerField(fieldID)
	if typ == nil {
		return nil
	}
	p := &RuntimeBucketProjection{
		fieldID: fieldID, narrow: typ == (iceberg.Int32Type{}),
		buckets: make(map[int32]runtimeBucketSpec),
	}
	for _, spec := range s.Table.Metadata().PartitionSpecs() {
		for _, field := range spec.FieldsBySourceID(fieldID) {
			transform, ok := field.Transform.(iceberg.BucketTransform)
			if ok && runtimeTransformSupported(field, typ) {
				p.buckets[int32(spec.ID())] = runtimeBucketSpec{fieldID: field.FieldID, transform: transform}
				break
			}
		}
	}
	if len(p.buckets) == 0 || len(p.buckets) > maxRuntimePartitionsPerSpec {
		return nil
	}
	return p
}

// Reset discards the previous build's projections.
func (p *RuntimeBucketProjection) Reset() {
	p.filters, p.values, p.ops = nil, 0, 0
}

// Add reports whether the projection still fits its work and memory budgets.
func (p *RuntimeBucketProjection) Add(key int64) bool {
	if p.narrow && (key < math.MinInt32 || key > math.MaxInt32) {
		return true
	}
	p.ops += len(p.buckets)
	if p.ops > maxRuntimeProjections {
		return false
	}
	if p.filters == nil {
		p.filters = make(map[int32]*runtimeSpecFilter, len(p.buckets))
		for specID, bucket := range p.buckets {
			p.filters[specID] = &runtimeSpecFilter{fieldID: bucket.fieldID, values: make(map[runtimePartitionValue]struct{})}
		}
	}
	literal := iceberg.NewLiteral(key)
	if p.narrow {
		literal = iceberg.NewLiteral(int32(key))
	}
	for specID, bucket := range p.buckets {
		result := bucket.transform.Apply(iceberg.Optional[iceberg.Literal]{Val: literal, Valid: true})
		if !result.Valid || result.Val == nil {
			return false
		}
		filter := p.filters[specID]
		value, ok := filter.normalize(result.Val.Any())
		if !ok {
			return false
		}
		if _, exists := filter.values[value]; exists {
			continue
		}
		if len(filter.values) == maxRuntimePartitionsPerSpec || p.values == maxRuntimePartitions {
			return false
		}
		filter.values[value] = struct{}{}
		p.values++
	}
	return true
}

// Filter transfers the complete build's projected buckets to the probe.
func (p *RuntimeBucketProjection) Filter() *RuntimePartitionFilter {
	return &RuntimePartitionFilter{FieldID: p.fieldID, projected: p.filters}
}
