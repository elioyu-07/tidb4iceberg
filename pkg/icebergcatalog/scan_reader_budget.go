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
	"slices"
	"sync"
)

type scanReaderBudget struct {
	mu     sync.Mutex
	active int
	leases []*scanReaderLease
}

// reserve gives a scan at least one reader so an already opened sibling cannot
// prevent it from progressing. All readers count against the allowance for
// additional prefetch on this node.
func (b *scanReaderBudget) reserve(requested, allowance int) (int, func()) {
	b.mu.Lock()
	workers := max(1, min(requested, allowance-b.active))
	b.active += workers
	b.mu.Unlock()
	return workers, sync.OnceFunc(func() {
		b.mu.Lock()
		b.active -= workers
		b.mu.Unlock()
	})
}

// tryReserveOne charges an adaptive task only while it is in flight. Like
// reserve, it lets a scan with no running task make progress.
func (b *scanReaderBudget) tryReserveOne(allowance int, mustProgress bool) func() {
	b.mu.Lock()
	if !mustProgress && b.active >= allowance {
		b.mu.Unlock()
		return nil
	}
	b.active++
	b.mu.Unlock()
	return func() {
		b.mu.Lock()
		b.active--
		b.mu.Unlock()
	}
}

// A lease counts admitted files, not a fixed pool held until query completion.
// Fair shares apply only to extra readers: every scan may still make progress
// with one reader, including when more scans than the node allowance are open.
type scanReaderLease struct {
	budget                       *scanReaderBudget
	requested, allowance, active int
	demand                       int
	closed                       bool
}

func (b *scanReaderBudget) lease(requested, allowance int) *scanReaderLease {
	l := &scanReaderLease{budget: b, requested: max(1, requested), demand: max(1, requested), allowance: max(1, allowance)}
	b.mu.Lock()
	b.leases = append(b.leases, l)
	b.mu.Unlock()
	return l
}

// setDemand publishes the usable current file window, not the query's upper
// concurrency limit. Zero demand means registered but not yet consuming.
func (l *scanReaderLease) setDemand(n int) {
	l.budget.mu.Lock()
	l.demand = min(l.requested, max(0, n))
	l.budget.mu.Unlock()
}

// fairShare distributes spare capacity by max-min demand, after accounting for
// non-lease readers. Existing files are not preempted; excess admissions drain
// at file boundaries. Stable registration order breaks indivisible ties.
func (l *scanReaderLease) fairShare() int {
	b := l.budget
	remaining := l.allowance - b.active
	for _, other := range b.leases {
		remaining += other.active
	}
	shares := make([]int, len(b.leases))
	for remaining > 0 {
		assigned := false
		for i, other := range b.leases {
			if shares[i] < other.demand && remaining > 0 {
				shares[i]++
				remaining--
				assigned = true
			}
		}
		if !assigned {
			break
		}
	}
	for i, other := range b.leases {
		if other == l {
			return max(1, shares[i])
		}
	}
	return 1
}

func (l *scanReaderLease) reserve(progress bool) func() {
	b := l.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	if l.closed || !(progress && l.active == 0) &&
		(b.active >= l.allowance || l.active >= l.fairShare()) {
		return nil
	}
	b.active++
	l.active++
	return sync.OnceFunc(func() {
		b.mu.Lock()
		b.active--
		l.active--
		b.mu.Unlock()
	})
}

func (l *scanReaderLease) close() {
	b := l.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	if l.closed {
		return
	}
	l.closed = true
	for i, other := range b.leases {
		if other == l {
			b.leases = slices.Delete(b.leases, i, i+1)
			break
		}
	}
}
