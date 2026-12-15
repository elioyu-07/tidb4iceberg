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
	"testing"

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
