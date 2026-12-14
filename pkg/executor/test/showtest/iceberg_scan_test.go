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
	"net/url"
	"sync/atomic"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/hadoop"
	"github.com/apache/iceberg-go/table"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

func TestIcebergStreamingSQL(t *testing.T) {
	t.Setenv("TIDB_ICEBERG_CATALOG_TOKEN", "")
	defer config.RestoreFunc()()
	warehouse := (&url.URL{Scheme: "file", Path: t.TempDir()}).String()
	before, after := makeIcebergScanFixture(t, warehouse)
	var loads atomic.Int64
	var advance atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/config":
			fmt.Fprint(w, `{"defaults":{},"overrides":{}}`)
		case "/v1/namespaces/analytics/tables":
			fmt.Fprint(w, `{"identifiers":[{"namespace":["analytics"],"name":"orders"}]}`)
		case "/v1/namespaces/analytics/tables/orders":
			count := loads.Add(1)
			tbl := before
			if advance.Load() && count > 1 {
				tbl = after
			}
			err := json.NewEncoder(w).Encode(map[string]any{
				"metadata-location": tbl.MetadataLocation(),
				"metadata":          tbl.Metadata(),
			})
			if err != nil {
				t.Errorf("encode Iceberg metadata: %v", err)
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	store := testkit.CreateMockStore(t)
	config.UpdateGlobal(func(c *config.Config) {
		c.Iceberg = config.IcebergCatalog{
			Schema: "lake", URI: server.URL, Namespace: []string{"analytics"}, DataRoot: warehouse,
		}
	})
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set tidb_init_chunk_size=2, tidb_max_chunk_size=32")
	tk.MustExec("create table native_ids (id bigint primary key, name varchar(20))")
	tk.MustExec("insert into native_ids values (1,'first'), (2,'second'), (99,'missing')")
	tk.MustQuery("select id, title from lake.orders order by id").Check(testkit.Rows("1 red", "2 <nil>"))
	tk.MustQuery("select count(*) from lake.orders").Check(testkit.Rows("2"))
	tk.MustQuery("select title from lake.orders where id = 2").Check(testkit.Rows("<nil>"))
	plan := fmt.Sprint(tk.MustQuery("explain select title from lake.orders where id = 2").Rows())
	require.Contains(t, plan, "IcebergScan")
	require.Contains(t, plan, "file filter:")
	full := fmt.Sprint(tk.MustQuery("explain analyze select title from lake.orders").Rows())
	pruned := fmt.Sprint(tk.MustQuery("explain analyze select title from lake.orders where id = 2").Rows())
	require.Contains(t, full, "files: 2")
	require.Contains(t, pruned, "files: 1")
	require.Contains(t, pruned, "peak_arrow_bytes:")
	tk.MustQuery("select o.title, n.name from lake.orders as o join native_ids as n on o.id = n.id order by n.id").
		Check(testkit.Rows("red first", "<nil> second"))
	require.Len(t, tk.MustQuery("select id from lake.orders limit 1").Rows(), 1)

	loads.Store(0)
	advance.Store(true)
	tk.MustQuery("select a.id, b.id from lake.orders a join lake.orders b on a.id = b.id order by a.id").
		Check(testkit.Rows("1 1", "2 2"))
	require.EqualValues(t, 1, loads.Load())
	tk.MustQuery("select id from lake.orders order by id").Check(testkit.Rows("1", "2", "3"))

	tk.MustContainErrMsg("select * from lake.orders for update", "require an autocommit SELECT")
	tk.MustContainErrMsg("prepare s from 'select id from lake.orders'", "prepared statements")
	tk.MustExec("begin")
	tk.MustContainErrMsg("select * from lake.orders", "require an autocommit SELECT")
	tk.MustExec("rollback")
}

func makeIcebergScanFixture(t *testing.T, warehouse string) (*table.Table, *table.Table) {
	t.Helper()
	ctx := context.Background()
	writer, err := hadoop.NewCatalog("fixture", warehouse, nil)
	require.NoError(t, err)
	require.NoError(t, writer.CreateNamespace(ctx, table.Identifier{"analytics"}, nil))
	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Required: true, Type: iceberg.Int64Type{}},
		iceberg.NestedField{ID: 2, Name: "title", Type: iceberg.StringType{}},
	)
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{SourceIDs: []int{1}, FieldID: 1000, Name: "id", Transform: iceberg.IdentityTransform{}})
	created, err := writer.CreateTable(ctx, table.Identifier{"analytics", "orders"}, sc, catalog.WithPartitionSpec(&spec))
	require.NoError(t, err)
	schema, err := table.SchemaToArrowSchema(sc, nil, true, false)
	require.NoError(t, err)
	appendRows := func(tbl *table.Table, ids []int64, titles []string, valid []bool) *table.Table {
		b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
		defer b.Release()
		b.Field(0).(*array.Int64Builder).AppendValues(ids, nil)
		b.Field(1).(*array.StringBuilder).AppendValues(titles, valid)
		record := b.NewRecordBatch()
		defer record.Release()
		reader, err := array.NewRecordReader(schema, []arrow.RecordBatch{record})
		require.NoError(t, err)
		defer reader.Release()
		tbl, err = tbl.Append(ctx, reader, nil)
		require.NoError(t, err)
		return tbl
	}
	before := appendRows(created, []int64{1, 2}, []string{"red", ""}, []bool{true, false})
	after := appendRows(before, []int64{3}, []string{"blue"}, nil)
	return before, after
}
