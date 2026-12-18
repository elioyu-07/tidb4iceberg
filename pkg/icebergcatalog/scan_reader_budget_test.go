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
	"github.com/stretchr/testify/require"
	"sync"
	"testing"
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

func TestIcebergReaderLeaseRebalancesAtFileBoundaries(t *testing.T) {
	var budget scanReaderBudget
	var leases []*scanReaderLease
	held := make([][]func(), 4)
	// Reproduce the old opening order: 4/4/1/1, without preempting files.
	for i, n := range []int{4, 4, 1, 1} {
		l := budget.lease(4, 8)
		leases = append(leases, l)
		for j := range n {
			put := l.reserve(j == 0)
			require.NotNil(t, put)
			held[i] = append(held[i], put)
		}
	}
	require.Equal(t, 10, budget.active) // only the one-per-scan progress exception
	for _, i := range []int{0, 1, 0, 1} {
		put := held[i][0]
		held[i] = held[i][1:]
		put()
		put() // stopping then closing must not return a file slot twice
		require.Nil(t, leases[i].reserve(false))
	}
	for _, i := range []int{2, 3} {
		put := leases[i].reserve(false)
		require.NotNil(t, put)
		held[i] = append(held[i], put)
	}
	for _, l := range leases {
		require.Equal(t, 2, l.active)
		require.Nil(t, l.reserve(false))
	}
	for i, l := range leases {
		for _, put := range held[i] {
			put()
		}
		l.close()
		l.close()
		require.Nil(t, l.reserve(true))
	}
	require.Zero(t, budget.active)
	require.Empty(t, budget.leases)
}

func TestIcebergReaderLeaseSpareCapacityAndClose(t *testing.T) {
	var budget scanReaderBudget
	a, b, c := budget.lease(1, 8), budget.lease(4, 8), budget.lease(4, 8)
	require.Equal(t, 1, a.fairShare())
	require.Equal(t, 4, b.fairShare())
	require.Equal(t, 3, c.fairShare())
	a.close()
	require.Equal(t, 4, c.fairShare())
	b.close()
	c.close()
	// Non-adaptive scans are charged before granting adaptive extras.
	_, put := budget.reserve(6, 8)
	defer put()
	d := budget.lease(4, 8)
	defer d.close()
	require.Equal(t, 2, d.fairShare())
	one, two := d.reserve(true), d.reserve(false)
	require.NotNil(t, one)
	require.NotNil(t, two)
	require.Nil(t, d.reserve(false))
	d.close() // close during cancellation must not release live files early
	require.Equal(t, 8, budget.active)
	one()
	two()
	require.Equal(t, 6, budget.active)
}

// Concurrent close, task completion and new scans must never double-release.
func TestIcebergReaderLeaseConcurrentCancellation(t *testing.T) {
	var budget scanReaderBudget
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			lease := budget.lease(4, 8)
			defer lease.close()
			for range 100 {
				release := lease.reserve(true)
				if release != nil {
					release()
					release()
				}
			}
		})
	}
	wg.Wait()
	require.Zero(t, budget.active)
	require.Empty(t, budget.leases)
}

func TestIcebergReaderLeaseUsableWindow(t *testing.T) {
	var budget scanReaderBudget
	var puts []func()
	defer func() {
		for _, put := range puts {
			put()
		}
		require.Zero(t, budget.active)
	}()
	for range 3 {
		l := budget.lease(4, 8)
		defer l.close()
		l.setDemand(prefetchWindowDemand([]int64{64 << 20, 64 << 20, 64 << 20, 64 << 20}, 0, 0, 4, 0))
		require.Equal(t, 1, l.demand)
		put := l.reserve(true)
		require.NotNil(t, put)
		puts = append(puts, put)
	}
	l := budget.lease(4, 8)
	defer l.close()
	l.setDemand(prefetchWindowDemand([]int64{10 << 20, 10 << 20, 10 << 20, 10 << 20}, 0, 0, 4, 0))
	for range 4 {
		put := l.reserve(false)
		require.NotNil(t, put)
		puts = append(puts, put)
	}
	require.Equal(t, 7, budget.active)
	// Open but not yet iterated scans cannot steal usable demand.
	waiting := budget.lease(4, 8)
	defer waiting.close()
	waiting.setDemand(0)
	require.Equal(t, 4, l.fairShare())
	require.Equal(t, 1, prefetchWindowDemand([]int64{64 << 20, 1, 1, 1}, 0, 0, 4, 0))
	require.Equal(t, 3, prefetchWindowDemand([]int64{64 << 20, 1, 1, 1}, 1, 0, 4, 0))
	require.Equal(t, 1, prefetchWindowDemand([]int64{64 << 20, 1, 1, 1}, 1, 1, 4, 64<<20))
	require.Equal(t, 1, prefetchWindowDemand([]int64{1, 1, 1}, 3, 1, 4, 1))
}
