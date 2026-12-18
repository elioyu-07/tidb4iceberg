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
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

func TestIcebergSQLManagedCatalog(t *testing.T) {
	defer config.RestoreFunc()()
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_REGION", "us-east-1")
	var requests, unrelatedTableLists atomic.Int64
	var replaced atomic.Bool
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/config":
			fmt.Fprint(w, `{"defaults":{},"overrides":{}}`)
		case "/v1/namespaces":
			fmt.Fprint(w, `{"namespaces":[["private"],["sales"]]}`)
		case "/v1/namespaces/private/tables":
			unrelatedTableLists.Add(1)
			http.Error(w, "private Catalog error", http.StatusForbidden)
		case "/v1/namespaces/sales":
			fmt.Fprint(w, `{"namespace":["sales"],"properties":{}}`)
		case "/v1/namespaces/sales/tables":
			fmt.Fprint(w, `{"identifiers":[{"namespace":["sales"],"name":"Orders"}]}`)
		case "/v1/namespaces/sales/tables/Orders":
			id := "6bf87366-c6e5-4bb8-aeb4-f72bb004a6f9"
			if replaced.Load() {
				id = "4c4f3efa-d4c6-4e2c-b7d9-189c01f817c0"
			}
			writeIcebergMetadata(w, id, false)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	originalTransport := http.DefaultTransport
	transport := server.Client().Transport.(*http.Transport).Clone()
	http.DefaultTransport = transport
	defer func() {
		http.DefaultTransport = originalTransport
		transport.CloseIdleConnections()
	}()

	store := testkit.CreateMockStore(t)
	admin := testkit.NewTestKit(t, store)
	require.NoError(t, admin.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "localhost"}, nil, nil, nil))
	admin.MustExec("create user catalog_admin, catalog_reader, catalog_role_reader, catalog_global_reader, catalog_native_reader")
	admin.MustExec("create role catalog_select_role")
	admin.MustExec("grant catalog_select_role to catalog_role_reader")
	admin.MustExec("grant select on *.* to catalog_global_reader")
	admin.MustExec("grant ICEBERG_CATALOG_ADMIN on *.* to catalog_admin")
	operator := testkit.NewTestKit(t, store)
	require.NoError(t, operator.Session().Auth(&auth.UserIdentity{Username: "catalog_admin", Hostname: "%"}, nil, nil, nil))
	createCatalog := fmt.Sprintf("create catalog sql_lake using iceberg options (uri='%s', data_root='s3://test')", server.URL)
	operator.MustExec(createCatalog)
	operator.MustExec(fmt.Sprintf("create catalog hidden_lake using iceberg options (uri='%s', data_root='s3://test')", server.URL))
	before := requests.Load()
	operator.MustQuery("show catalogs").Check(testkit.Rows("hidden_lake", "sql_lake"))
	require.Equal(t, before, requests.Load())
	admin.MustExec("create database sales")
	admin.MustExec("create table sales.orders(id bigint)")
	admin.MustExec("insert into sales.orders values (42)")
	admin.MustQuery("select id from sales.orders").Check(testkit.Rows("42"))
	admin.MustQuery("select * from sql_lake.sales.orders").Check(testkit.Rows())
	reader := testkit.NewTestKit(t, store)
	require.NoError(t, reader.Session().Auth(&auth.UserIdentity{Username: "catalog_reader", Hostname: "%"}, nil, nil, nil))
	before = requests.Load()
	reader.MustQuery("show catalogs").Check(testkit.Rows())
	require.Equal(t, before, requests.Load(), "discovery must not contact Catalogs without candidate grants")
	reader.MustGetErrCode("show create table sql_lake.sales.orders", mysql.ErrTableaccessDenied)
	admin.MustExec("grant select on sql_lake.sales.orders to catalog_reader")
	reader.MustQuery("show catalogs").Check(testkit.Rows("sql_lake"))
	require.Zero(t, unrelatedTableLists.Load(), "discovery listed tables in a namespace without grants")
	reader.MustQuery("show tables from sql_lake.sales").Check(testkit.Rows("Orders"))
	reader.MustQuery("select * from sql_lake.sales.orders").Check(testkit.Rows())
	reader.MustGetErrCode("select * from sales.orders", mysql.ErrTableaccessDenied)
	ddl := reader.MustQuery("show create table sql_lake.sales.orders").Rows()
	require.Len(t, ddl, 1)
	require.Equal(t, "Orders", ddl[0][0])
	require.Contains(t, ddl[0][1], "CREATE TABLE `sql_lake`.`sales`.`Orders`")
	require.Contains(t, ddl[0][1], "`ID` bigint(20) NOT NULL")
	require.Contains(t, ddl[0][1], "`category` longtext")
	require.Contains(t, ddl[0][1], "COMMENT 'owner''s category'")
	require.Contains(t, ddl[0][1], "read-only external table")
	require.NotContains(t, ddl[0][1], "s3://")
	reader.MustGetErrCode("show create table sales.orders", mysql.ErrTableaccessDenied)
	before = requests.Load()
	require.Contains(t, admin.MustQuery("show create table sales.orders").Rows()[0][1], "ENGINE=InnoDB")
	require.Equal(t, before, requests.Load(), "native SHOW CREATE TABLE must not contact Catalogs")
	reader.MustContainErrMsg("show create catalog sql_lake", "ICEBERG_CATALOG_ADMIN")

	roleReader := testkit.NewTestKit(t, store)
	require.NoError(t, roleReader.Session().Auth(&auth.UserIdentity{Username: "catalog_role_reader", Hostname: "%"}, nil, nil, nil))
	admin.MustExec("grant select on sql_lake.sales.orders to catalog_select_role")
	roleReader.MustExec("set role none")
	roleReader.MustQuery("show catalogs").Check(testkit.Rows())
	roleReader.MustGetErrCode("show create table sql_lake.sales.orders", mysql.ErrTableaccessDenied)
	roleReader.MustExec("set role catalog_select_role")
	roleReader.MustQuery("show catalogs").Check(testkit.Rows("sql_lake"))
	roleReader.MustQuery("show create table sql_lake.sales.orders").CheckAt([]int{0}, testkit.Rows("Orders"))
	admin.MustExec("revoke select on sql_lake.sales.orders from catalog_select_role")
	roleReader.MustQuery("show catalogs").Check(testkit.Rows())
	roleReader.MustGetErrCode("show create table sql_lake.sales.orders", mysql.ErrTableaccessDenied)

	admin.MustExec("grant select on `%`.* to catalog_native_reader")
	nativeReader := testkit.NewTestKit(t, store)
	require.NoError(t, nativeReader.Session().Auth(&auth.UserIdentity{Username: "catalog_native_reader", Hostname: "%"}, nil, nil, nil))
	before = requests.Load()
	nativeReader.MustQuery("show catalogs").Check(testkit.Rows())
	require.Equal(t, before, requests.Load(), "native wildcard grants must not expose external Catalogs")

	globalReader := testkit.NewTestKit(t, store)
	require.NoError(t, globalReader.Session().Auth(&auth.UserIdentity{Username: "catalog_global_reader", Hostname: "%"}, nil, nil, nil))
	before = requests.Load()
	globalReader.MustQuery("show catalogs").Check(testkit.Rows("hidden_lake", "sql_lake"))
	require.Equal(t, before, requests.Load())

	replaced.Store(true)
	reader.MustGetErrCode("show create table sql_lake.sales.orders", mysql.ErrTableaccessDenied)
	reader.MustQuery("show catalogs").Check(testkit.Rows())
	replaced.Store(false)
	reader.MustQuery("show catalogs").Check(testkit.Rows("sql_lake"))
	reader.MustContainErrMsg("drop catalog sql_lake", "ICEBERG_CATALOG_ADMIN")

	operator.MustExec("alter catalog sql_lake set options (warehouse='other')")
	reader.MustGetErrCode("select * from sql_lake.sales.orders", mysql.ErrTableaccessDenied)
	operator.MustExec("alter catalog sql_lake set options (warehouse='')")
	reader.MustGetErrCode("select * from sql_lake.sales.orders", mysql.ErrTableaccessDenied)
	admin.MustExec("grant select on sql_lake.sales.orders to catalog_reader")
	operator.MustExec("drop catalog sql_lake")
	operator.MustExec("drop catalog hidden_lake")
	operator.MustQuery("show catalogs").Check(testkit.Rows())
	operator.MustExec(createCatalog)
	reader.MustQuery("show catalogs").Check(testkit.Rows())
	reader.MustGetErrCode("select * from sql_lake.sales.orders", mysql.ErrTableaccessDenied)
	admin.MustQuery("select * from sql_lake.sales.orders").Check(testkit.Rows())

	admin.MustGetErrCode("alter catalog sql_lake add mapping lake_sales to namespace ('sales')", mysql.ErrParse)
	admin.MustGetErrCode("alter catalog sql_lake drop mapping lake_sales", mysql.ErrParse)
	admin.MustGetErrCode("create external table test.orders(id bigint)", mysql.ErrParse)
	admin.MustGetErrCode("create external table test.orders using iceberg options (catalog_name='sql_lake', namespace='sales', table_name='orders')", mysql.ErrParse)

}

func TestIcebergPreparedSchemaInspection(t *testing.T) {
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_REGION", "us-east-1")
	var tableLoads atomic.Int64
	var renamed, replaced atomic.Bool
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/config":
			fmt.Fprint(w, `{"defaults":{},"overrides":{}}`)
		case "/v1/namespaces/sales":
			fmt.Fprint(w, `{"namespace":["sales"],"properties":{}}`)
		case "/v1/namespaces":
			fmt.Fprint(w, `{"namespaces":[["sales"]]}`)
		case "/v1/namespaces/sales/tables":
			fmt.Fprint(w, `{"identifiers":[{"namespace":["sales"],"name":"Orders"}]}`)
		case "/v1/namespaces/sales/tables/Orders":
			tableLoads.Add(1)
			id := "6bf87366-c6e5-4bb8-aeb4-f72bb004a6f9"
			if replaced.Load() {
				id = "4c4f3efa-d4c6-4e2c-b7d9-189c01f817c0"
			}
			writeIcebergMetadata(w, id, renamed.Load())
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	originalTransport := http.DefaultTransport
	transport := server.Client().Transport.(*http.Transport).Clone()
	http.DefaultTransport = transport
	defer func() {
		http.DefaultTransport = originalTransport
		transport.CloseIdleConnections()
	}()

	store := testkit.CreateMockStore(t)
	admin := testkit.NewTestKit(t, store)
	admin.MustExec(fmt.Sprintf("create catalog schema_lake using iceberg options (uri='%s', data_root='s3://test')", server.URL))
	admin.MustExec("create user schema_reader")
	admin.MustExec("grant select on schema_lake.sales.orders to schema_reader")
	reader := testkit.NewTestKit(t, store)
	require.NoError(t, reader.Session().Auth(&auth.UserIdentity{Username: "schema_reader", Hostname: "%"}, nil, nil, nil))
	reader.MustExec("prepare schema_columns from 'show columns from schema_lake.sales.orders'")
	reader.MustExec("prepare schema_desc from 'describe schema_lake.sales.orders'")
	executes := []string{"execute schema_columns", "execute schema_desc"}
	for _, sql := range executes {
		reader.MustQuery(sql).CheckAt([]int{0}, testkit.Rows("ID", "category"))
	}

	// Only the external schema changes. The table UUID, column IDs and TiDB
	// schema version are unchanged; neither statement is prepared again.
	renamed.Store(true)
	reader.MustQuery("show columns from schema_lake.sales.orders").
		CheckAt([]int{0}, testkit.Rows("ID", "renamed_category"))
	for _, sql := range executes {
		before := tableLoads.Load()
		reader.MustQuery(sql).CheckAt([]int{0}, testkit.Rows("ID", "renamed_category"))
		require.Equal(t, before+1, tableLoads.Load(), "each execution must load the current table")
	}

	// The old grant must not follow a new table with the same SQL name.
	replaced.Store(true)
	for _, sql := range executes {
		reader.MustGetErrCode(sql, mysql.ErrTableaccessDenied)
	}
	replaced.Store(false)
	for _, sql := range executes {
		reader.MustQuery(sql).CheckAt([]int{0}, testkit.Rows("ID", "renamed_category"))
	}
	admin.MustExec("revoke select on schema_lake.sales.orders from schema_reader")
	for _, sql := range executes {
		reader.MustGetErrCode(sql, mysql.ErrTableaccessDenied)
	}
}

func writeIcebergMetadata(w http.ResponseWriter, uuid string, renamed bool) {
	schemaID := 0
	var evolution string
	if renamed {
		schemaID = 1
		evolution = `,{"type":"struct","schema-id":1,"fields":[
			{"id":1,"name":"ID","required":true,"type":"long"},
			{"id":2,"name":"renamed_category","required":false,"type":"string","doc":"owner's category"}
		]}`
	}
	fmt.Fprintf(w, `{"metadata-location":"s3://test/metadata/%05d.json","metadata":{
		"format-version":2,"table-uuid":%q,"location":"s3://test",
		"last-sequence-number":0,"last-updated-ms":1797233725038,"last-column-id":2,
		"current-schema-id":%d,"schemas":[{"type":"struct","schema-id":0,"fields":[
			{"id":1,"name":"ID","required":true,"type":"long"},
			{"id":2,"name":"category","required":false,"type":"string","doc":"owner's category"}
		]}%s],
		"default-spec-id":0,"partition-specs":[{"spec-id":0,"fields":[]}],"last-partition-id":999,
		"default-sort-order-id":0,"sort-orders":[{"order-id":0,"fields":[]}],
		"current-snapshot-id":-1,"refs":{},"snapshots":[],"snapshot-log":[],"metadata-log":[]
	}}`, schemaID, uuid, schemaID, evolution)
}
