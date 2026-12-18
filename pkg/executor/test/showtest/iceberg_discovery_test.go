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

package showtest

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

func TestIcebergCatalogDiscoveryHint(t *testing.T) {
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_REGION", "us-east-1")
	const (
		numTables   = 128
		tablesPath  = "/v1/namespaces/sales/tables"
		ordersUUID  = "6bf87366-c6e5-4bb8-aeb4-f72bb004a6f9"
		replacement = "4c4f3efa-d4c6-4e2c-b7d9-189c01f817c0"
	)
	const (
		normal = iota
		renamed
		collision
		replaced
		stalled
		stallOnce
		cancelCaller
	)
	type identifier struct {
		Namespace []string `json:"namespace"`
		Name      string   `json:"name"`
	}
	var requests, loads atomic.Int64
	var mode atomic.Int32
	callerCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/config":
			fmt.Fprint(w, `{"defaults":{},"overrides":{}}`)
		case "/v1/namespaces":
			fmt.Fprint(w, `{"namespaces":[["sales"]]}`)
		case tablesPath:
			names := make([]identifier, 0, numTables+1)
			for i := range numTables - 1 {
				names = append(names, identifier{[]string{"sales"}, fmt.Sprintf("t%03d", i)})
			}
			name := "Orders"
			if mode.Load() == renamed {
				name = "RenamedOrders"
			}
			names = append(names, identifier{[]string{"sales"}, name})
			if mode.Load() == collision {
				names = append(names, identifier{[]string{"sales"}, "orders"})
			}
			_ = json.NewEncoder(w).Encode(map[string][]identifier{"identifiers": names})
		default:
			name, ok := strings.CutPrefix(r.URL.Path, tablesPath+"/")
			if !ok {
				http.NotFound(w, r)
				return
			}
			loads.Add(1)
			if name == "Orders" || name == "RenamedOrders" {
				switch mode.Load() {
				case renamed:
					if name != "RenamedOrders" {
						http.NotFound(w, r)
						return
					}
				case replaced:
					writeIcebergMetadata(w, replacement, false)
					return
				case stalled:
					<-r.Context().Done()
					return
				case stallOnce:
					mode.Store(normal)
					<-r.Context().Done()
					return
				case cancelCaller:
					cancel()
					<-r.Context().Done()
					return
				}
				writeIcebergMetadata(w, ordersUUID, false)
				return
			}
			var i int
			if _, err := fmt.Sscanf(name, "t%d", &i); err != nil || i < 0 || i >= numTables-1 {
				http.NotFound(w, r)
				return
			}
			writeIcebergMetadata(w, fmt.Sprintf("00000000-0000-4000-8000-%012x", i), false)
		}
	}))
	defer server.Close()
	oldTransport := http.DefaultTransport
	transport := server.Client().Transport.(*http.Transport).Clone()
	http.DefaultTransport = transport
	defer func() {
		http.DefaultTransport = oldTransport
		transport.CloseIdleConnections()
	}()

	store := testkit.CreateMockStore(t)
	admin := testkit.NewTestKit(t, store)
	require.NoError(t, admin.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "localhost"}, nil, nil, nil))
	admin.MustExec("create user first_reader, last_reader")
	admin.MustExec(fmt.Sprintf("create catalog big_lake using iceberg options (uri='%s', data_root='s3://test')", server.URL))
	admin.MustExec("grant select on big_lake.sales.t000 to first_reader")
	admin.MustExec("grant select on big_lake.sales.orders to last_reader")
	newReader := func(user string) *testkit.TestKit {
		tk := testkit.NewTestKit(t, store)
		require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: user, Hostname: "%"}, nil, nil, nil))
		return tk
	}
	first, last := newReader("first_reader"), newReader("last_reader")
	type counts struct{ requests, loads int64 }
	query := func(label string, tk *testkit.TestKit, visible bool) counts {
		r0, l0 := requests.Load(), loads.Load()
		start := time.Now()
		want := testkit.Rows()
		if visible {
			want = testkit.Rows("big_lake")
		}
		tk.MustQuery("show catalogs").Check(want)
		got := counts{requests.Load() - r0, loads.Load() - l0}
		t.Logf("%s: requests=%d loads=%d elapsed=%s", label, got.requests, got.loads, time.Since(start))
		return got
	}

	require.Equal(t, counts{4, 1}, query("first/cold", first, true))
	require.Equal(t, counts{4, 1}, query("first/warm", first, true))
	for range 3 {
		// Each fresh session is cold, even if the same principal has queried before.
		last = newReader("last_reader")
		require.Equal(t, counts{131, 128}, query("last/cold", last, true))
	}
	for range 3 {
		require.Equal(t, counts{4, 1}, query("last/warm", last, true))
	}

	mode.Store(renamed)
	require.Equal(t, counts{131, 128}, query("rename/missing hint", last, true))
	require.Equal(t, counts{4, 1}, query("rename/warm", last, true))

	mode.Store(normal)
	require.Equal(t, counts{131, 128}, query("rename back/missing hint", last, true))
	mode.Store(collision)
	require.Equal(t, counts{3, 0}, query("case collision", last, false))

	mode.Store(normal)
	query("relearn", last, true)
	mode.Store(replaced)
	require.Equal(t, counts{131, 128}, query("same-name replacement/no match", last, false))
	require.Equal(t, counts{131, 128}, query("no match/fallback", last, false))
	mode.Store(normal)
	query("relearn after replacement", last, true)

	admin.MustExec("grant select on big_lake.sales.t000 to last_reader")
	admin.MustExec("revoke select on big_lake.sales.orders from last_reader")
	require.Equal(t, counts{5, 2}, query("revoke/fallback to another grant", last, true))
	require.Equal(t, counts{4, 1}, query("revoke/warm alternate", last, true))

	admin.MustExec("grant select on big_lake.sales.orders to last_reader")
	admin.MustExec("revoke select on big_lake.sales.t000 from last_reader")
	query("relearn before stall", last, true)
	admin.MustExec("grant select on big_lake.sales.t000 to last_reader")
	mode.Store(stalled)
	require.Equal(t, counts{5, 2}, query("hint timeout/fallback to another grant", last, true))

	mode.Store(normal)
	admin.MustExec("revoke select on big_lake.sales.t000 from last_reader")
	query("relearn after stall", last, true)
	mode.Store(stallOnce)
	require.Equal(t, counts{132, 129}, query("hint timeout/retry in normal order", last, true))
	mode.Store(cancelCaller)
	before := requests.Load()
	rs, err := last.ExecWithContext(callerCtx, "show catalogs")
	require.NoError(t, err)
	defer rs.Close()
	require.ErrorContains(t, rs.Next(callerCtx, rs.NewChunk(nil)), context.Canceled.Error())
	require.Equal(t, int64(4), requests.Load()-before, "caller cancellation must not issue fallback requests")
}
