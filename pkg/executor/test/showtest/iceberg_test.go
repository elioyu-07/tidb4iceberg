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

func TestIcebergCatalogSQL(t *testing.T) {
	const oldUUID = "6bf87366-c6e5-4bb8-aeb4-f72bb004a6f9"
	const newUUID = "3f1cd1ea-85ec-4dc2-adfd-7053e6faaa4d"
	var tableUUID atomic.Value
	tableUUID.Store(oldUUID)
	var publishNew, publishCollision atomic.Bool
	const namespace = `{"namespace":["analytics"],"name":%q}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Errorf("unexpected Catalog method %s", r.Method)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/config":
			fmt.Fprint(w, `{"defaults":{},"overrides":{"prefix":"test"}}`)
		case "/v1/test/namespaces/analytics/tables":
			if r.URL.Query().Get("pageToken") == "next" {
				fmt.Fprintf(w, `{"identifiers":[`+namespace+`]}`, "Daily")
				return
			}
			fmt.Fprintf(w, `{"identifiers":[`+namespace, "Orders")
			if publishNew.Load() {
				fmt.Fprintf(w, ","+namespace, "NewTable")
			}
			if publishCollision.Load() {
				fmt.Fprintf(w, ","+namespace, "orders")
			}
			fmt.Fprint(w, `],"next-page-token":"next"}`)
		case "/v1/test/namespaces/analytics/tables/Orders":
			writeIcebergMetadata(w, tableUUID.Load().(string))
		case "/v1/test/namespaces/analytics/tables/Daily":
			writeIcebergMetadata(w, "9c03b026-f9e8-4cf5-8c0b-370ed2512caf")
		case "/v1/test/namespaces/analytics/tables/NewTable":
			writeIcebergMetadata(w, "1bee556c-4164-457c-a6ff-34780b6de9da")
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	t.Setenv("TIDB_ICEBERG_CATALOG_TOKEN", "")
	defer config.RestoreFunc()()
	store := testkit.CreateMockStore(t)
	admin := testkit.NewTestKit(t, store)
	require.NoError(t, admin.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "localhost"}, nil, nil, nil))
	admin.MustExec("use test")
	admin.MustExec("create table native (id int)")
	admin.MustExec("insert into native values (42)")
	admin.MustExec(`create user 'lake_reader'@'%'`)
	admin.MustExec("create role lake_role")
	admin.MustExec("grant lake_role to lake_reader")
	admin.MustExec("set default role lake_role to lake_reader")
	config.UpdateGlobal(func(c *config.Config) {
		c.Iceberg = config.IcebergCatalog{Schema: "lake", URI: server.URL, Namespace: []string{"analytics"}}
	})
	reader := testkit.NewTestKit(t, store)
	require.NoError(t, reader.Session().Auth(&auth.UserIdentity{Username: "lake_reader", Hostname: "%"}, nil, nil, nil))

	admin.MustQuery("show databases like 'lake'").Check(testkit.Rows("lake"))
	admin.MustQuery("show tables from lake").Check(testkit.Rows("Daily", "Orders"))
	admin.MustQuery("show full tables from lake like 'Ord%'").Check(testkit.Rows("Orders BASE TABLE"))
	admin.MustQuery("desc lake.orders").Check(testkit.Rows("ID bigint(20) NO  <nil> ", "category longtext YES  <nil> "))
	admin.MustQuery("desc lake.orders ID").Check(testkit.Rows("ID bigint(20) NO  <nil> "))
	admin.MustContainErrMsg("select * from lake.orders", "iceberg scans require data-root")
	require.Regexp(t, `TableFullScan_[0-9]+ \[iceberg\]`, admin.MustQuery("explain select * from lake.orders").String())
	admin.MustContainErrMsg("create database lake", "Iceberg schema is read-only")
	admin.MustContainErrMsg("drop database lake", "Iceberg schema is read-only")
	admin.MustContainErrMsg("create table lake.new_table (a int)", "Iceberg schema is read-only")
	admin.MustContainErrMsg("create external table lake.new_table (a int)", "Iceberg schema is read-only")
	admin.MustContainErrMsg("drop table if exists lake.orders", "Iceberg schema is read-only")
	admin.MustContainErrMsg("insert into lake.orders values (1)", "Iceberg schema is read-only")
	admin.MustContainErrMsg("grant insert on lake.orders to lake_reader", "table-level SELECT only")

	reader.MustGetErrCode("desc lake.orders", mysql.ErrTableaccessDenied)
	reader.MustGetErrCode("desc lake.missing", mysql.ErrTableaccessDenied)
	reader.MustGetErrCode("select * from lake.orders", mysql.ErrTableaccessDenied)
	admin.MustExec("grant select on LAKE.ORDERS to lake_role")
	reader.MustExec("use lake")
	reader.MustQuery("show tables").Check(testkit.Rows("Orders"))
	reader.MustQuery("desc orders ID").Check(testkit.Rows("ID bigint(20) NO  <nil> "))
	reader.MustGetErrCode("desc daily", mysql.ErrTableaccessDenied)

	publishNew.Store(true)
	admin.MustQuery("show tables from lake").Check(testkit.Rows("Daily", "NewTable", "Orders"))
	reader.MustQuery("show tables").Check(testkit.Rows("Orders"))

	admin.MustExec("revoke select on lake.orders from lake_role")
	reader.MustGetErrCode("desc orders", mysql.ErrTableaccessDenied)
	admin.MustExec("grant select on lake.orders to lake_role")
	tableUUID.Store(newUUID)
	reader.MustQuery("show tables").Check(testkit.Rows())
	reader.MustGetErrCode("desc orders", mysql.ErrTableaccessDenied)
	admin.MustExec("grant select on lake.orders to lake_role")
	reader.MustQuery("desc orders ID").Check(testkit.Rows("ID bigint(20) NO  <nil> "))

	publishCollision.Store(true)
	require.ErrorContains(t, admin.QueryToErr("show tables from lake"), "collide in TiDB")
	admin.MustContainErrMsg("desc lake.orders", "collide in TiDB")
	admin.MustQuery("select id from test.native").Check(testkit.Rows("42"))

	config.UpdateGlobal(func(c *config.Config) { c.Iceberg.Schema = "test" })
	admin.MustQuery("show tables from test like 'native'").Check(testkit.Rows("native"))
	admin.MustQuery("select id from test.native").Check(testkit.Rows("42"))
}

func TestIcebergNamedCatalogSQL(t *testing.T) {
	t.Setenv("TIDB_ICEBERG_CATALOG_TOKEN", "legacy-token-must-not-be-used")
	defer config.RestoreFunc()()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.Header.Get("Authorization") != "" {
			t.Error("an anonymous named Catalog must receive only unauthenticated reads")
			http.Error(w, "unexpected request", http.StatusForbidden)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/config":
			fmt.Fprint(w, `{"defaults":{},"overrides":{}}`)
		case "/v1/namespaces/analytics/tables":
			fmt.Fprint(w, `{"identifiers":[{"namespace":["analytics"],"name":"Orders"},{"namespace":["analytics"],"name":"Customers"}]}`)
		case "/v1/namespaces/org\x1ffinance/tables":
			fmt.Fprint(w, `{"identifiers":[{"namespace":["org","finance"],"name":"Orders"}]}`)
		case "/v1/namespaces/analytics/tables/Orders", "/v1/namespaces/org\x1ffinance/tables/Orders":
			writeIcebergMetadata(w, "6bf87366-c6e5-4bb8-aeb4-f72bb004a6f9")
		case "/v1/namespaces/analytics/tables/Customers":
			writeIcebergMetadata(w, "9c03b026-f9e8-4cf5-8c0b-370ed2512caf")
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	store := testkit.CreateMockStore(t)
	config.UpdateGlobal(func(c *config.Config) {
		c.Iceberg = config.IcebergCatalog{
			Catalogs: map[string]config.IcebergNamedCatalog{
				"warehouse": {
					URI: server.URL, DataRoot: "s3://test",
					Namespaces: map[string][]string{
						"lake_analytics": {"analytics"},
						"lake_finance":   {"org", "finance"},
					},
				},
			},
		}
	})
	admin := testkit.NewTestKit(t, store)
	require.NoError(t, admin.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "localhost"}, nil, nil, nil))
	admin.MustExec("create user 'catalog_reader'@'%'")
	admin.MustQuery("show databases like 'lake_%'").Check(testkit.Rows("lake_analytics", "lake_finance"))
	admin.MustQuery("show tables from lake_analytics").Check(testkit.Rows("Customers", "Orders"))
	admin.MustQuery("show tables from lake_finance").Check(testkit.Rows("Orders"))
	admin.MustContainErrMsg("create database lake_finance", "read-only")
	admin.MustContainErrMsg("create external table lake_finance.extra (id bigint)", "read-only")
	admin.MustExec("grant select on lake_analytics.orders to catalog_reader")

	reader := testkit.NewTestKit(t, store)
	require.NoError(t, reader.Session().Auth(&auth.UserIdentity{Username: "catalog_reader", Hostname: "%"}, nil, nil, nil))
	reader.MustQuery("show databases like 'lake_%'").Check(testkit.Rows("lake_analytics"))
	reader.MustExec("use lake_analytics")
	reader.MustQuery("show tables").Check(testkit.Rows("Orders"))
	reader.MustQuery("describe orders ID").Check(testkit.Rows("ID bigint(20) NO  <nil> "))
	reader.MustGetErrCode("describe customers", mysql.ErrTableaccessDenied)
	reader.MustGetErrCode("describe lake_finance.orders", mysql.ErrTableaccessDenied)
	admin.MustExec("revoke select on lake_analytics.orders from catalog_reader")
	reader.MustGetErrCode("describe orders", mysql.ErrTableaccessDenied)
}

func TestIcebergSQLManagedCatalog(t *testing.T) {
	defer config.RestoreFunc()()
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_REGION", "us-east-1")
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/config":
			fmt.Fprint(w, `{"defaults":{},"overrides":{}}`)
		case "/v1/namespaces/sales":
			fmt.Fprint(w, `{"namespace":["sales"],"properties":{}}`)
		case "/v1/namespaces/sales/tables":
			fmt.Fprint(w, `{"identifiers":[{"namespace":["sales"],"name":"Orders"}]}`)
		case "/v1/namespaces/sales/tables/Orders":
			writeIcebergMetadata(w, "6bf87366-c6e5-4bb8-aeb4-f72bb004a6f9")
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
	admin.MustExec("create user catalog_admin, catalog_reader")
	admin.MustExec("grant ICEBERG_CATALOG_ADMIN on *.* to catalog_admin")
	operator := testkit.NewTestKit(t, store)
	require.NoError(t, operator.Session().Auth(&auth.UserIdentity{Username: "catalog_admin", Hostname: "%"}, nil, nil, nil))
	createCatalog := fmt.Sprintf("create catalog sql_lake using iceberg options (uri='%s', data_root='s3://test')", server.URL)
	operator.MustExec(createCatalog)
	operator.MustQuery("show catalogs").Check(testkit.Rows("sql_lake"))
	operator.MustContainErrMsg("alter catalog sql_lake add mapping bad_lake to namespace ('missing')", "check namespace failed")
	operator.MustExec("alter catalog sql_lake add mapping lake_sales to namespace ('sales')")
	require.Contains(t, operator.MustQuery("show create catalog sql_lake").String(), "ADD MAPPING `lake_sales`")
	admin.MustContainErrMsg("create database lake_sales", "read-only")
	admin.MustContainErrMsg("drop database lake_sales", "read-only")
	const register = "create external table test.orders_ext using iceberg options " +
		"(catalog_name='Sql_Lake', namespace='sales', table_name='Orders')"
	admin.MustExec(register)
	admin.MustQuery("select * from test.orders_ext").Check(testkit.Rows())
	admin.MustExec("grant select on lake_sales.orders to catalog_reader")
	reader := testkit.NewTestKit(t, store)
	require.NoError(t, reader.Session().Auth(&auth.UserIdentity{Username: "catalog_reader", Hostname: "%"}, nil, nil, nil))
	reader.MustQuery("show databases where `Database` = 'lake_sales'").Check(testkit.Rows("lake_sales"))
	reader.MustExec("use lake_sales")
	reader.MustQuery("show tables").Check(testkit.Rows("Orders"))
	reader.MustQuery("select * from orders").Check(testkit.Rows())
	reader.MustContainErrMsg("show catalogs", "ICEBERG_CATALOG_ADMIN")
	reader.MustContainErrMsg("drop catalog sql_lake", "ICEBERG_CATALOG_ADMIN")

	operator.MustExec("alter catalog sql_lake drop mapping lake_sales")
	operator.MustExec("alter catalog sql_lake add mapping lake_sales to namespace ('sales')")
	reader.MustQuery("show databases where `Database` = 'lake_sales'").Check(testkit.Rows())
	reader.MustGetErrCode("use lake_sales", mysql.ErrDBaccessDenied)
	reader.MustGetErrCode("select * from orders", mysql.ErrTableaccessDenied)
	admin.MustQuery("select * from test.orders_ext").Check(testkit.Rows())
	operator.MustExec("alter catalog sql_lake set options (warehouse='other')")
	admin.MustContainErrMsg("select * from test.orders_ext", "register the table again")
	operator.MustExec("alter catalog sql_lake set options (warehouse='')")
	admin.MustContainErrMsg("select * from test.orders_ext", "register the table again")
	operator.MustExec("drop catalog sql_lake")
	operator.MustQuery("show catalogs").Check(testkit.Rows())
	admin.MustContainErrMsg("select * from test.orders_ext", "register the table again")
	operator.MustExec(createCatalog)
	admin.MustContainErrMsg("select * from test.orders_ext", "register the table again")
	admin.MustExec("drop table test.orders_ext")
	admin.MustExec(register)
	admin.MustQuery("select * from test.orders_ext").Check(testkit.Rows())
	admin.MustExec("create database lake_sales")
}

func writeIcebergMetadata(w http.ResponseWriter, uuid string) {
	fmt.Fprintf(w, `{"metadata-location":"s3://test/metadata/00000.json","metadata":{
		"format-version":2,"table-uuid":%q,"location":"s3://test",
		"last-sequence-number":0,"last-updated-ms":1797233725038,"last-column-id":2,
		"current-schema-id":0,"schemas":[{"type":"struct","schema-id":0,"fields":[
			{"id":1,"name":"ID","required":true,"type":"long"},
			{"id":2,"name":"category","required":false,"type":"string"}
		]}],
		"default-spec-id":0,"partition-specs":[{"spec-id":0,"fields":[]}],"last-partition-id":999,
		"default-sort-order-id":0,"sort-orders":[{"order-id":0,"fields":[]}],
		"current-snapshot-id":-1,"refs":{},"snapshots":[],"snapshot-log":[],"metadata-log":[]
	}}`, uuid)
}
