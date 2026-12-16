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
	admin.MustExec("create database sales")
	admin.MustExec("create table sales.orders(id bigint)")
	admin.MustExec("insert into sales.orders values (42)")
	admin.MustQuery("select id from sales.orders").Check(testkit.Rows("42"))
	admin.MustQuery("select * from sql_lake.sales.orders").Check(testkit.Rows())
	admin.MustExec("grant select on sql_lake.sales.orders to catalog_reader")
	reader := testkit.NewTestKit(t, store)
	require.NoError(t, reader.Session().Auth(&auth.UserIdentity{Username: "catalog_reader", Hostname: "%"}, nil, nil, nil))
	reader.MustQuery("show tables from sql_lake.sales").Check(testkit.Rows("Orders"))
	reader.MustQuery("select * from sql_lake.sales.orders").Check(testkit.Rows())
	reader.MustGetErrCode("select * from sales.orders", mysql.ErrTableaccessDenied)
	reader.MustContainErrMsg("show catalogs", "ICEBERG_CATALOG_ADMIN")
	reader.MustContainErrMsg("drop catalog sql_lake", "ICEBERG_CATALOG_ADMIN")

	operator.MustExec("alter catalog sql_lake set options (warehouse='other')")
	reader.MustGetErrCode("select * from sql_lake.sales.orders", mysql.ErrTableaccessDenied)
	operator.MustExec("alter catalog sql_lake set options (warehouse='')")
	reader.MustGetErrCode("select * from sql_lake.sales.orders", mysql.ErrTableaccessDenied)
	admin.MustExec("grant select on sql_lake.sales.orders to catalog_reader")
	operator.MustExec("drop catalog sql_lake")
	operator.MustQuery("show catalogs").Check(testkit.Rows())
	operator.MustExec(createCatalog)
	reader.MustGetErrCode("select * from sql_lake.sales.orders", mysql.ErrTableaccessDenied)
	admin.MustQuery("select * from sql_lake.sales.orders").Check(testkit.Rows())

	admin.MustGetErrCode("alter catalog sql_lake add mapping lake_sales to namespace ('sales')", mysql.ErrParse)
	admin.MustGetErrCode("alter catalog sql_lake drop mapping lake_sales", mysql.ErrParse)
	admin.MustGetErrCode("create external table test.orders(id bigint)", mysql.ErrParse)
	admin.MustGetErrCode("create external table test.orders using iceberg options (catalog_name='sql_lake', namespace='sales', table_name='orders')", mysql.ErrParse)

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
