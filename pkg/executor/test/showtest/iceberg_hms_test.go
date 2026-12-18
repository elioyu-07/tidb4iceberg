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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/thrift/lib/go/thrift"
	"github.com/beltran/gohive/hive_metastore"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

type hiveMetastoreFixture struct {
	hive_metastore.ThriftHiveMetastore
	metadataLocation string
	nextLocation     string
	loads            atomic.Int64
	requests         atomic.Int64
}

func (h *hiveMetastoreFixture) GetAllDatabases(context.Context) ([]string, error) {
	h.requests.Add(1)
	return []string{"test"}, nil
}

func (h *hiveMetastoreFixture) GetAllTables(context.Context, string) ([]string, error) {
	h.requests.Add(1)
	return []string{"orders", "raw"}, nil
}

func (h *hiveMetastoreFixture) table(database, name string) (*hive_metastore.Table, error) {
	h.requests.Add(1)
	result := &hive_metastore.Table{DbName: database, TableName: name, Sd: hive_metastore.NewStorageDescriptor()}
	switch name {
	case "orders":
		location := h.metadataLocation
		if h.loads.Add(1) > 1 && h.nextLocation != "" {
			location = h.nextLocation
		}
		result.Parameters = map[string]string{"table_type": "ICEBERG", "metadata_location": location}
	case "escaped":
		result.Parameters = map[string]string{"table_type": "ICEBERG", "metadata_location": "s3://fixture-bucket/private/table.json"}
	case "raw":
		result.TableType = "EXTERNAL_TABLE"
	default:
		return nil, hive_metastore.NewNoSuchObjectException()
	}
	return result, nil
}

func (h *hiveMetastoreFixture) GetTableReq(_ context.Context, req *hive_metastore.GetTableRequest) (*hive_metastore.GetTableResult_, error) {
	tbl, err := h.table(req.DbName, req.TblName)
	if err != nil {
		return nil, err
	}
	return &hive_metastore.GetTableResult_{Table: tbl}, nil
}

func (h *hiveMetastoreFixture) GetTableObjectsByNameReq(_ context.Context, req *hive_metastore.GetTablesRequest) (*hive_metastore.GetTablesResult_, error) {
	tables := make([]*hive_metastore.Table, 0, len(req.TblNames))
	for _, name := range req.TblNames {
		tbl, err := h.table(req.DbName, name)
		if err != nil {
			return nil, err
		}
		tables = append(tables, tbl)
	}
	return &hive_metastore.GetTablesResult_{Tables: tables}, nil
}

func TestIcebergHiveMetastoreSQL(t *testing.T) {
	admin, hive, objectRequests, store := setupIcebergHiveMetastore(t, false)
	hiveBefore, storageBefore := hive.requests.Load(), objectRequests.Load()
	admin.MustQuery("select label from test.hms_dimension order by id").Check(testkit.Rows("first", "second"))
	require.Equal(t, hiveBefore, hive.requests.Load())
	require.Equal(t, storageBefore, objectRequests.Load())
	admin.MustGetErrCode("select * from hms_lake.test.raw", mysql.ErrNoSuchTable)
	admin.MustGetErrCode("select * from hms_lake.test.missing", mysql.ErrNoSuchTable)
	admin.MustContainErrMsg("select * from hms_lake.test.escaped", "data-root")
	require.Equal(t, storageBefore, objectRequests.Load(), "a catalog pointer outside DATA_ROOT reached S3")

	admin.MustExec("create user hms_reader")
	reader := testkit.NewTestKit(t, store)
	require.NoError(t, reader.Session().Auth(&auth.UserIdentity{Username: "hms_reader", Hostname: "%"}, nil, nil, nil))
	reader.MustGetErrCode("select id from hms_lake.test.orders", mysql.ErrTableaccessDenied)
	reader.MustGetErrCode("show create table hms_lake.test.orders", mysql.ErrTableaccessDenied)
	reader.MustQuery("show catalogs").Check(testkit.Rows())
	admin.MustExec("grant select on hms_lake.test.orders to hms_reader")
	reader.MustQuery("show catalogs").Check(testkit.Rows("hms_lake"))
	require.Contains(t, reader.MustQuery("show create table hms_lake.TEST.ORDERS").Rows()[0][1], "`hms_lake`.`TEST`.`orders`")
	reader.MustQuery("select id,title from hms_lake.TEST.ORDERS for version as of 1 order by id").
		Check(testkit.Rows("1 red", "2 <nil>"))
	admin.MustQuery("select d.label,o.title from hms_lake.test.orders o join test.hms_dimension d on o.id=d.id order by d.id").
		Check(testkit.Rows("first red", "second <nil>"))
}

func setupIcebergHiveMetastore(t testing.TB, versioned bool) (*testkit.TestKit, *hiveMetastoreFixture, *atomic.Int64, kv.Storage) {
	t.Helper()
	return setupSizedIcebergHiveMetastore(t, versioned, 2)
}

func setupSizedIcebergHiveMetastore(t testing.TB, versioned bool, rows int) (*testkit.TestKit, *hiveMetastoreFixture, *atomic.Int64, kv.Storage) {
	t.Helper()
	const root = "s3://fixture-bucket/warehouse"
	const metadataName = "/metadata/v1.metadata.json"
	objects, metadata, next := icebergSizedFixture(t, root, versioned, rows)
	encoded, err := json.Marshal(metadata)
	require.NoError(t, err)
	objects["/fixture-bucket/warehouse"+metadataName] = encoded
	hive := &hiveMetastoreFixture{metadataLocation: root + metadataName}
	if next != nil {
		const nextName = "/metadata/v2.metadata.json"
		encoded, err := json.Marshal(next)
		require.NoError(t, err)
		objects["/fixture-bucket/warehouse"+nextName] = encoded
		hive.nextLocation = root + nextName
	}
	var objectRequests atomic.Int64
	objectServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		objectRequests.Add(1)
		data, ok := objects[r.URL.Path]
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("ETag", fmt.Sprintf("%q", r.URL.Path))
		http.ServeContent(w, r, r.URL.Path, time.Time{}, bytes.NewReader(data))
	}))
	t.Cleanup(objectServer.Close)
	t.Setenv("AWS_ENDPOINT_URL_S3", objectServer.URL)
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_ACCESS_KEY_ID", "fixture")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "fixture")
	t.Setenv("AWS_SESSION_TOKEN", "")

	socket, err := thrift.NewTServerSocket("127.0.0.1:0")
	require.NoError(t, err)
	require.NoError(t, socket.Listen())
	server := thrift.NewTSimpleServer4(hive_metastore.NewThriftHiveMetastoreProcessor(hive), socket,
		thrift.NewTTransportFactory(), thrift.NewTBinaryProtocolFactoryConf(nil))
	done := make(chan error, 1)
	go func() { done <- server.Serve() }()
	t.Cleanup(func() {
		require.NoError(t, server.Stop())
		require.NoError(t, <-done)
	})

	store := testkit.CreateMockStore(t)
	admin := testkit.NewTestKit(t, store)
	require.NoError(t, admin.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "localhost"}, nil, nil, nil))
	admin.MustExec(fmt.Sprintf("create catalog hms_lake using iceberg options (uri='thrift://%s', data_root='%s')",
		socket.Addr().String(), root))
	admin.MustQuery("show catalogs").Check(testkit.Rows("hms_lake"))
	admin.MustQuery("show tables in hms_lake.test").Check(testkit.Rows("orders"))
	admin.MustExec("create table test.hms_dimension (id bigint primary key, label varchar(10))")
	admin.MustExec("insert into test.hms_dimension values (1,'first'),(2,'second')")

	return admin, hive, &objectRequests, store
}

func TestIcebergHiveMetastoreStatementSnapshot(t *testing.T) {
	admin, hive, _, _ := setupIcebergHiveMetastore(t, true)
	const query = "select count(*), max(a.id), max(b.id) from hms_lake.test.orders a cross join hms_lake.TEST.orders b"
	hive.loads.Store(0)
	admin.MustQuery(query).Check(testkit.Rows("4 2 2"))
	require.EqualValues(t, 1, hive.loads.Load())
	admin.MustQuery("select count(*) from hms_lake.test.orders").Check(testkit.Rows("3"))
	admin.MustQuery("select count(*) from hms_lake.test.orders for version as of 1 a cross join hms_lake.TEST.orders for version as of 2 b").Check(testkit.Rows("6"))

	admin.MustExec("prepare self_join from '" + query + "'")
	hive.loads.Store(0)
	admin.MustQuery("execute self_join").Check(testkit.Rows("4 2 2"))
	require.EqualValues(t, 1, hive.loads.Load())
	admin.MustQuery("execute self_join").Check(testkit.Rows("9 3 3"))
	require.EqualValues(t, 2, hive.loads.Load())
}

// BenchmarkTiLakeExternalBoundary compares the same native and Iceberg queries
// before and after changing the scan boundary. Network endpoints are local.
func BenchmarkTiLakeExternalBoundary(b *testing.B) {
	const readSQL = "select title from hms_lake.test.orders where id > 0"
	peakPattern := regexp.MustCompile(`peak_arrow_bytes: ([0-9]+)`)
	for _, tc := range []struct {
		name, sql    string
		expectedRows int
		fixtureRows  int
		firstOnly    bool
	}{
		{"native-plan", "explain select label from test.hms_dimension where id > 0", 0, 2, false},
		{"iceberg-plan", "explain " + readSQL, 0, 2, false},
		{"iceberg-first-batch", readSQL, 2, 2, true},
		{"iceberg-drain", readSQL, 2, 2, false},
		{"iceberg-dense-first", readSQL, 32768, 32768, true},
		{"iceberg-dense-drain", readSQL, 32768, 32768, false},
	} {
		b.Run(tc.name, func(b *testing.B) {
			admin, hive, objects, _ := setupSizedIcebergHiveMetastore(b, false, tc.fixtureRows)
			admin.MustQuery(tc.sql)
			var peak uint64
			if tc.expectedRows > 0 {
				info := admin.MustQuery("explain analyze " + tc.sql).String()
				matches := peakPattern.FindStringSubmatch(info)
				if len(matches) != 2 {
					b.Fatalf("scan did not report Arrow peak: %s", info)
				}
				var err error
				peak, err = strconv.ParseUint(matches[1], 10, 64)
				if err != nil || peak == 0 {
					b.Fatalf("invalid peak Arrow bytes: %v (%v)", peak, err)
				}
			}
			beforeHMS, beforeS3 := hive.requests.Load(), objects.Load()
			var first time.Duration
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				start := time.Now()
				rs, err := admin.ExecWithContext(b.Context(), tc.sql)
				if err != nil {
					b.Fatal(err)
				}
				req := rs.NewChunk(nil)
				rows := 0
				for {
					err = rs.Next(b.Context(), req)
					rows += req.NumRows()
					if err != nil || tc.firstOnly || req.NumRows() == 0 {
						break
					}
				}
				if tc.firstOnly {
					first += time.Since(start)
				}
				closeErr := rs.Close()
				wrong := tc.expectedRows != 0 && (rows == 0 || rows > tc.expectedRows || !tc.firstOnly && rows != tc.expectedRows)
				if err != nil || closeErr != nil || wrong {
					b.Fatalf("rows=%d; read: %v; close: %v", rows, err, closeErr)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(hive.requests.Load()-beforeHMS)/float64(b.N), "hms/op")
			b.ReportMetric(float64(objects.Load()-beforeS3)/float64(b.N), "s3/op")
			if peak != 0 {
				b.ReportMetric(float64(peak), "peak-arrow-B")
				if tc.firstOnly {
					b.ReportMetric(float64(first.Nanoseconds())/float64(b.N), "ns/first")
				} else {
					b.ReportMetric(float64(tc.expectedRows*b.N)/b.Elapsed().Seconds(), "rows/s")
				}
			}
		})
	}
}
