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
	"iter"
	"math"
	"sync"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
)

func scanTaskFileBytes(task table.FileScanTask) int64 {
	size := max(0, task.File.FileSizeBytes())
	for _, files := range [...][]table.FileScanTask{} {
		_ = files
	}
	for _, f := range task.DeleteFiles {
		size += min(max(0, f.FileSizeBytes()), math.MaxInt64-size)
	}
	for _, f := range task.EqualityDeleteFiles {
		size += min(max(0, f.FileSizeBytes()), math.MaxInt64-size)
	}
	return size
}

// automaticReadTarget raises the opt-in default for wide, sustained reads.
// Planned file bytes are a proxy for the work, not projected bytes or memory
// consumption. Require enough work to amortize every additional reader.
func automaticReadTarget(tasks []table.FileScanTask, wideProjection bool, baseline, allowance int) int {
	const maxAutomaticReaders = 4
	limit := min(maxAutomaticReaders, allowance, len(tasks))
	if !wideProjection || limit <= baseline {
		return baseline
	}
	var planned int64
	for _, task := range tasks {
		size := task.File.FileSizeBytes()
		if size <= 0 || task.Start != 0 || task.Length != size ||
			len(task.DeleteFiles)+len(task.EqualityDeleteFiles)+len(task.DeletionVectorFiles) != 0 {
			return baseline
		}
		planned += min(size, int64(limit)*maxPrefetchDataBytes-planned)
	}
	return max(baseline, int(planned/maxPrefetchDataBytes))
}

func hasWideProjection(scan *table.Scan) bool {
	schema, err := scan.Projection()
	if err != nil {
		return false
	}
	for _, field := range schema.Fields() {
		switch field.Type.(type) {
		case iceberg.StringType, iceberg.BinaryType:
			return true
		}
	}
	return false
}

// Adaptive prefetch is useful only if a contiguous group can beat the
// largest-file cap. Keep the SDK's shared footer and delete-file loaders for
// split or delete-bearing tasks, unknown weights and ordinary uniform scans.
func adaptivePrefetchWeights(tasks []table.FileScanTask, legacy, requested int, enabled bool) []int64 {
	if !enabled || requested <= legacy {
		return nil
	}
	weights := make([]int64, len(tasks))
	seen := make(map[string]struct{}, len(tasks))
	var total int64
	fits := false
	for i, task := range tasks {
		n := task.File.FileSizeBytes()
		if n <= 0 || task.Start != 0 || task.Length != n ||
			len(task.DeleteFiles)+len(task.EqualityDeleteFiles) != 0 {
			return nil
		}
		path := task.File.FilePath()
		if _, exists := seen[path]; exists {
			return nil
		}
		seen[path] = struct{}{}
		// Use one saturated weight for files that must read alone. This
		// also bounds the arithmetic in the sliding window.
		weights[i] = min(n, maxPrefetchDataBytes)
		total += weights[i]
		if i > legacy {
			total -= weights[i-legacy-1]
		}
		fits = fits || i >= legacy && total <= maxPrefetchDataBytes
	}
	if !fits {
		return nil
	}
	return weights
}

// Uniform full-file scans need the same file-boundary admission as skewed
// scans. Keep deletes, splits, unknown sizes and duplicate files in the SDK
// path so its shared loaders and their semantics remain unchanged.
func redistributableTaskWeights(tasks []table.FileScanTask) []int64 {
	weights := make([]int64, len(tasks))
	seen := make(map[string]struct{}, len(tasks))
	for i, task := range tasks {
		n := task.File.FileSizeBytes()
		if n <= 0 || task.Start != 0 || task.Length != n ||
			len(task.DeleteFiles)+len(task.EqualityDeleteFiles)+len(task.DeletionVectorFiles) != 0 {
			return nil
		}
		path := task.File.FilePath()
		if _, ok := seen[path]; ok {
			return nil
		}
		seen[path] = struct{}{}
		weights[i] = min(n, maxPrefetchDataBytes)
	}
	return weights
}

// Bound record descriptors even for very large or corrupt file row counts.
// The file-weight byte cap still bounds admitted full files as in the SDK path;
// it is an estimated compressed-byte bound, not a decoded Arrow/RSS limit.
func taskRecordBuffers(tasks []table.FileScanTask, batchSize int) []int {
	const maxBufferedBatchesPerFile = 1024
	sizes := make([]int, len(tasks))
	for i, task := range tasks {
		rows := task.File.Count()
		if rows > 0 && batchSize > 0 {
			sizes[i] = int(min(1+(rows-1)/int64(batchSize), maxBufferedBatchesPerFile))
		}
	}
	return sizes
}

type prefetchReader func(int) (iter.Seq2[arrow.RecordBatch, error], error)

type prefetchStream struct {
	records <-chan arrow.RecordBatch
	release func()
	bytes   int64
}

// prefetchedRecords retains task order and uses a bounded record handoff for
// every task. The next task is admitted only when both a reader slot and
// estimated compressed bytes are available. The same cancellable context
// must be used by the task readers and the underlying object opens.
func prefetchedRecords(ctx context.Context, cancel context.CancelCauseFunc, weights []int64, buffers []int, readers int,
	reserve func(bool) func(), read prefetchReader, stats *ScanStats,
) iter.Seq2[arrow.RecordBatch, error] {
	return func(yield func(arrow.RecordBatch, error) bool) {
		var wg sync.WaitGroup
		active := make([]prefetchStream, 0, readers)
		defer func() {
			cancel(nil)
			wg.Wait()
			for _, task := range active {
				for record := range task.records {
					record.Release()
				}
				task.release()
			}
		}()
		var used int64
		next := 0
		initial := true
		for next < len(weights) || len(active) != 0 {
			for next < len(weights) && len(active) < readers && ctx.Err() == nil {
				weight := weights[next]
				if used+weight > maxPrefetchDataBytes {
					break
				}
				release := reserve(len(active) == 0)
				if release == nil {
					break
				}
				capacity := 0
				if len(buffers) != 0 {
					capacity = buffers[next]
				}
				ch := make(chan arrow.RecordBatch, capacity)
				active = append(active, prefetchStream{records: ch, release: release, bytes: weight})
				used += weight
				if stats != nil {
					stats.ReadConcurrency = max(stats.ReadConcurrency, len(active))
					stats.PeakPrefetchBytes = max(stats.PeakPrefetchBytes, used)
				}
				task := next
				next++
				wg.Go(func() {
					defer close(ch)
					records, err := read(task)
					if err != nil {
						cancel(err)
						return
					}
					for record, err := range records {
						if err != nil {
							cancel(err)
							return
						}
						select {
						case ch <- record:
						case <-ctx.Done():
							record.Release()
							return
						}
					}
				})
			}
			if initial {
				if stats != nil {
					stats.InitialReadConcurrency = len(active)
				}
				initial = false
			}
			if ctx.Err() != nil {
				yield(nil, context.Cause(ctx))
				return
			}
			head := active[0]
		drain:
			for {
				select {
				case <-ctx.Done():
					yield(nil, context.Cause(ctx))
					return
				case record, ok := <-head.records:
					if !ok {
						break drain
					}
					if !yield(record, nil) {
						return
					}
				}
			}
			head.release()
			used -= head.bytes
			copy(active, active[1:])
			active[len(active)-1] = prefetchStream{}
			active = active[:len(active)-1]
		}
		if err := context.Cause(ctx); err != nil {
			yield(nil, err)
		}
	}
}
