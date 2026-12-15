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
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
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
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

func TestIcebergCreateTableSQL(t *testing.T) {
	t.Setenv("TIDB_ICEBERG_CATALOG_TOKEN", "")
	defer config.RestoreFunc()()
	ctx := context.Background()
	warehouse := (&url.URL{Scheme: "file", Path: t.TempDir()}).String()
	writer, err := hadoop.NewCatalog("fixture", warehouse, nil)
	require.NoError(t, err)
	ns := table.Identifier{"org", "analytics"}
	require.NoError(t, writer.CreateNamespace(ctx, ns[:1], nil))
	require.NoError(t, writer.CreateNamespace(ctx, ns, nil))

	var posts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		collection := "/v1/test/namespaces/org\x1fanalytics/tables"
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/config":
			fmt.Fprint(w, `{"defaults":{},"overrides":{"prefix":"test"}}`)
		case r.Method == http.MethodGet && r.URL.Path == collection:
			type identifier struct {
				Namespace table.Identifier `json:"namespace"`
				Name      string           `json:"name"`
			}
			names := make([]identifier, 0)
			for id, err := range writer.ListTables(r.Context(), ns) {
				if err != nil {
					http.Error(w, "list failed", http.StatusInternalServerError)
					return
				}
				names = append(names, identifier{Namespace: ns, Name: id[len(id)-1]})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"identifiers": names})
		case r.Method == http.MethodPost && r.URL.Path == collection:
			posts.Add(1)
			var request struct {
				Name       string             `json:"name"`
				Schema     *iceberg.Schema    `json:"schema"`
				Properties iceberg.Properties `json:"properties"`
				Stage      bool               `json:"stage-create"`
			}
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.Stage {
				http.Error(w, "invalid fixture create request", http.StatusBadRequest)
				return
			}
			created, err := writer.CreateTable(r.Context(), table.Identifier{ns[0], ns[1], request.Name}, request.Schema, catalog.WithProperties(request.Properties))
			if errors.Is(err, catalog.ErrTableAlreadyExists) {
				w.WriteHeader(http.StatusConflict)
				_, _ = fmt.Fprint(w, `{"error":{"type":"AlreadyExistsException","message":"already exists","code":409}}`)
				return
			}
			if request.Name == "lost_response" && err == nil {
				http.Error(w, "response lost after create", http.StatusServiceUnavailable)
				return
			}
			writeCreatedTable(w, created, err)
		case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, collection+"/"):
			name := strings.TrimPrefix(r.URL.Path, collection+"/")
			tbl, err := writer.LoadTable(r.Context(), table.Identifier{ns[0], ns[1], name})
			writeCreatedTable(w, tbl, err)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	store := testkit.CreateMockStore(t)
	config.UpdateGlobal(func(c *config.Config) {
		c.Iceberg = config.IcebergCatalog{Schema: "lake", URI: server.URL, Namespace: ns, DataRoot: warehouse, AllowCreateTable: true}
	})
	admin := testkit.NewTestKit(t, store)
	require.NoError(t, admin.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "localhost"}, nil, nil, nil))
	admin.MustExec("create user 'lake_ddl'@'%'")
	admin.MustExec("grant select on lake.* to 'lake_ddl'@'%'")

	tk := testkit.NewTestKit(t, store)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "lake_ddl", Hostname: "%"}, nil, nil, nil))
	tk.MustGetErrCode("create external table lake.orders (id bigint)", mysql.ErrTableaccessDenied)
	require.Zero(t, posts.Load())
	admin.MustExec("grant create on lake.* to 'lake_ddl'@'%'")

	tk.MustExec("use lake")
	tk.MustContainErrMsg("create table implicit (id bigint)", "use CREATE EXTERNAL TABLE")
	tk.MustContainErrMsg("create external table rejected (id bigint primary key)", "unsupported Iceberg CREATE TABLE option")
	tk.MustContainErrMsg("create external table also_rejected (id bigint unsigned)", "unsigned")
	require.Zero(t, posts.Load())

	tk.MustExec("create external table Orders (id bigint not null, title varchar(120) comment 'item title')")
	require.EqualValues(t, 1, posts.Load())
	tk.MustQuery("show tables").Check(testkit.Rows("orders"))
	tk.MustQuery("desc orders").Check(testkit.Rows("id bigint(20) NO  <nil> ", "title longtext YES  <nil> "))
	tk.MustQuery("select count(*) from orders").Check(testkit.Rows("0"))
	require.Contains(t, tk.MustQuery("explain analyze select count(*) from orders").String(),
		"metadata_count: true, data_files_opened: 0")
	tk.MustQuery("show snapshots from orders").Check(testkit.Rows())
	tk.MustExec("create external table if not exists LAKE.ORDERS (id bigint)")
	tk.MustGetErrCode("create external table orders (id bigint)", mysql.ErrTableExists)
	require.EqualValues(t, 1, posts.Load())
	tk.MustContainErrMsg("insert into orders values (1,'a')", "read-only")
	tk.MustContainErrMsg("drop table orders", "read-only")

	tbl, err := writer.LoadTable(ctx, table.Identifier{ns[0], ns[1], "orders"})
	require.NoError(t, err)
	require.Equal(t, 2, tbl.Metadata().Version())
	require.Equal(t, "item title", tbl.Schema().Field(1).Doc)
	schema, err := table.SchemaToArrowSchema(tbl.Schema(), nil, true, false)
	require.NoError(t, err)
	b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer b.Release()
	b.Field(0).(*array.Int64Builder).Append(7)
	b.Field(1).(*array.StringBuilder).Append("from catalog writer")
	rec := b.NewRecordBatch()
	defer rec.Release()
	rows, err := array.NewRecordReader(schema, []arrow.RecordBatch{rec})
	require.NoError(t, err)
	defer rows.Release()
	_, err = tbl.Append(ctx, rows, nil)
	require.NoError(t, err)
	tk.MustQuery("select id, title from orders").Check(testkit.Rows("7 from catalog writer"))
	plan := tk.MustQuery("explain analyze select id, title from orders")
	require.Regexp(t, `TableFullScan_[0-9]+ \[iceberg\]`, plan.String())
	require.Contains(t, plan.String(), "files: 1")
	require.Regexp(t, `read_bytes: [1-9][0-9]*`, plan.String())

	tk.MustContainErrMsg("create external table lost_response (id bigint)", "run SHOW TABLES before retrying")
	tk.MustExec("create external table if not exists lost_response (id bigint)")
	require.EqualValues(t, 2, posts.Load())
	tk.MustQuery("select count(*) from lost_response").Check(testkit.Rows("0"))

	admin.MustExec("create database native_create_test")
	admin.MustContainErrMsg("create external table native_create_test.orders (id bigint)", "requires a schema mapped to an Iceberg catalog")
	admin.MustExec("create table native_create_test.orders (id bigint primary key)")
	admin.MustExec("insert into native_create_test.orders values (5)")
	admin.MustQuery("select id from native_create_test.orders").Check(testkit.Rows("5"))
	admin.MustQuery("explain select id from native_create_test.orders").CheckContain("cop[tikv]")
	tk.MustQuery("select id from lake.orders").Check(testkit.Rows("7"))
}

func writeCreatedTable(w http.ResponseWriter, tbl *table.Table, err error) {
	if err != nil {
		http.Error(w, "fixture table unavailable", http.StatusNotFound)
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{
		"metadata-location": tbl.MetadataLocation(),
		"metadata":          tbl.Metadata(),
	})
}
