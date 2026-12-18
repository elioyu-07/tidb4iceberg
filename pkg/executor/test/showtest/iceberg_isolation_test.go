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
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

func TestIcebergNativeCatalogIsolation(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(c *config.Config) { c.Iceberg = config.IcebergCatalog{} })
	const dataRoot = "s3://fixture-bucket/warehouse"
	objects, metadata, uppercaseMetadata := icebergVersionedFixture(t, dataRoot, true)
	var catalogRequests, objectRequests, parquetRequests atomic.Int64
	objectServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		objectRequests.Add(1)
		object, ok := objects[r.URL.Path]
		if !ok {
			http.NotFound(w, r)
			return
		}
		if strings.HasSuffix(r.URL.Path, ".parquet") {
			parquetRequests.Add(1)
		}
		w.Header().Set("ETag", fmt.Sprintf("%q", r.URL.Path))
		http.ServeContent(w, r, r.URL.Path, time.Time{}, bytes.NewReader(object))
	}))
	defer objectServer.Close()
	t.Setenv("AWS_ENDPOINT_URL_S3", objectServer.URL)
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("AWS_ACCESS_KEY_ID", "fixture")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "fixture")
	t.Setenv("AWS_SESSION_TOKEN", "")

	catalogServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		catalogRequests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/config":
			fmt.Fprint(w, `{"defaults":{},"overrides":{}}`)
		case "/v1/namespaces/test/tables":
			fmt.Fprint(w, `{"identifiers":[{"namespace":["test"],"name":"orders"}]}`)
		case "/v1/namespaces/TEST/tables":
			fmt.Fprint(w, `{"identifiers":[{"namespace":["TEST"],"name":"orders"}]}`)
		case "/v1/namespaces/test/tables/orders", "/v1/namespaces/TEST/tables/orders":
			current := metadata
			location := dataRoot + "/metadata/v1.metadata.json"
			if strings.Contains(r.URL.Path, "/TEST/") {
				current = uppercaseMetadata
				location = dataRoot + "/metadata/v2.metadata.json"
			}
			err := json.NewEncoder(w).Encode(map[string]any{
				"metadata-location": location,
				"metadata":          current,
			})
			if err != nil {
				t.Errorf("encode Iceberg metadata: %v", err)
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer catalogServer.Close()
	originalTransport := http.DefaultTransport
	transport := catalogServer.Client().Transport.(*http.Transport).Clone()
	http.DefaultTransport = transport
	defer func() {
		http.DefaultTransport = originalTransport
		transport.CloseIdleConnections()
	}()

	store := testkit.CreateMockStore(t)
	admin := testkit.NewTestKit(t, store)
	require.NoError(t, admin.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "localhost"}, nil, nil, nil))
	admin.MustExec("use test")
	admin.MustExec("create table orders (id bigint primary key, dim int, amount int, confidential int)")
	admin.MustExec("create table dims (id int primary key, label varchar(10))")
	admin.MustExec("insert into orders values (1,10,5,100),(2,10,9,200),(3,20,2,300)")
	admin.MustExec("insert into dims values (10,'first'),(20,'second')")
	admin.MustExec("create user isolation_reader")
	admin.MustExec("grant select (id,amount) on test.orders to isolation_reader")
	admin.MustExec("prepare native_statement from 'select amount from test.orders where id = ?'")
	admin.MustExec("set @id = 2")
	reader := testkit.NewTestKit(t, store)
	require.NoError(t, reader.Session().Auth(&auth.UserIdentity{Username: "isolation_reader", Hostname: "%"}, nil, nil, nil))
	reader.MustExec("prepare native_describe from 'describe test.orders'")

	const point = "select amount from test.orders where id=2"
	const join = "select d.label,sum(o.amount) from orders o join dims d on o.dim=d.id group by d.label order by d.label"
	const group = "select dim,count(*) from orders group by dim order by dim"
	checkNative := func() [][]string {
		admin.MustQuery(point).Check(testkit.Rows("9"))
		admin.MustQuery(join).Check(testkit.Rows("first 14", "second 2"))
		admin.MustQuery(group).Check(testkit.Rows("10 2", "20 1"))
		admin.MustQuery("with filtered as (select id from orders where amount>2) select count(*) from filtered").
			Check(testkit.Rows("2"))
		admin.MustQuery("execute native_statement using @id").Check(testkit.Rows("9"))
		reader.MustQuery("execute native_describe").CheckAt([]int{0}, testkit.Rows("id", "amount"))
		reader.MustQuery(point).Check(testkit.Rows("9"))
		reader.MustGetErrCode("select confidential from test.orders where id=2", mysql.ErrColumnaccessDenied)

		shapes := make([][]string, 0, 3)
		for _, sql := range []string{point, join, group} {
			for _, row := range admin.MustQuery("explain format='brief' " + sql).Rows() {
				// Compare operator, task and access object independently of row estimates.
				shapes = append(shapes, []string{row[0].(string), row[2].(string), row[3].(string)})
			}
		}
		return shapes
	}

	admin.MustQuery("show catalogs").Check(testkit.Rows())
	before := checkNative()
	require.Zero(t, catalogRequests.Load())
	require.Zero(t, objectRequests.Load())
	admin.MustExec(fmt.Sprintf("create catalog isolation_lake using iceberg options (uri='%s', data_root='%s')",
		catalogServer.URL, dataRoot))
	admin.MustQuery("show catalogs").Check(testkit.Rows("isolation_lake"))
	catalogBefore, objectsBefore := catalogRequests.Load(), objectRequests.Load()
	require.Equal(t, before, checkNative())
	require.Equal(t, catalogBefore, catalogRequests.Load(), "native queries contacted the external Catalog")
	require.Equal(t, objectsBefore, objectRequests.Load(), "native queries contacted object storage")

	// A successful external read must reach both counters and open real Parquet data.
	admin.MustQuery("select id,title from isolation_lake.test.orders order by id").Check(testkit.Rows("1 red", "2 <nil>"))
	require.Greater(t, catalogRequests.Load(), catalogBefore)
	require.Greater(t, objectRequests.Load(), objectsBefore)
	require.Positive(t, parquetRequests.Load())

	objectsBeforeDescribe := objectRequests.Load()
	admin.MustExec("prepare external_describe from 'describe isolation_lake.test.orders'")
	admin.MustQuery("execute external_describe").CheckAt([]int{0}, testkit.Rows("id", "title"))
	require.Equal(t, objectsBeforeDescribe, objectRequests.Load(), "external DESCRIBE must not read objects")

	// Both tables use the same database and table names. Only the binding
	// identifies which relation owns each column's SELECT requirement.
	const external = "select e.title from isolation_lake.test.orders e order by e.id"
	const mixed = "select e.id,n.amount from isolation_lake.test.orders e join test.orders n on e.id=n.id order by e.id"
	reader.MustGetErrCode(external, mysql.ErrTableaccessDenied)
	admin.MustExec("grant select on isolation_lake.test.orders to isolation_reader")
	reader.MustQuery(external).Check(testkit.Rows("red", "<nil>"))
	reader.MustQuery(mixed).Check(testkit.Rows("1 5", "2 9"))
	reader.MustQuery("select count(*) from (select e.title as title from isolation_lake.test.orders e) d").
		Check(testkit.Rows("2"))
	reader.MustQuery("select count(*) from isolation_lake.test.orders e join test.orders n on e.id=n.id").
		Check(testkit.Rows("2"))
	reader.MustGetErrCode("select n.confidential from isolation_lake.test.orders e join test.orders n on e.id=n.id",
		mysql.ErrColumnaccessDenied)
	reader.MustExec("prepare mixed_privileges from '" + mixed + "'")
	reader.MustQuery("execute mixed_privileges").Check(testkit.Rows("1 5", "2 9"))

	admin.MustExec("revoke select (id,amount) on test.orders from isolation_reader")
	reader.MustQuery(external).Check(testkit.Rows("red", "<nil>"))
	reader.MustGetErrCode("select count(*) from test.orders", mysql.ErrTableaccessDenied)
	reader.MustGetErrCode("execute mixed_privileges", mysql.ErrColumnaccessDenied)

	admin.MustExec("grant select (id,amount) on test.orders to isolation_reader")
	admin.MustExec("revoke select on isolation_lake.test.orders from isolation_reader")
	reader.MustQuery(point).Check(testkit.Rows("9"))
	reader.MustGetErrCode("execute mixed_privileges", mysql.ErrTableaccessDenied)
	admin.MustQuery("select count(*),max(a.id),max(b.id) from isolation_lake.test.orders a cross join isolation_lake.TEST.orders b").Check(testkit.Rows("6 2 3"))
}

func icebergVersionedFixture(t testing.TB, root string, includeSecond bool) (map[string][]byte, table.Metadata, table.Metadata) {
	t.Helper()
	return icebergSizedFixture(t, root, includeSecond, 2)
}

func icebergSizedFixture(t testing.TB, root string, includeSecond bool, rows int) (map[string][]byte, table.Metadata, table.Metadata) {
	t.Helper()
	warehouse := (&url.URL{Scheme: "file", Path: t.TempDir()}).String()
	ids, titles, valid := []int64{1, 2}, []string{"red", ""}, []bool{true, false}
	if rows > 2 {
		ids, titles, valid = make([]int64, rows), make([]string, rows), nil
		for i := range rows {
			ids[i] = 1 + int64(i%2)
			titles[i] = "dense test row"
		}
	}
	first, second := makeIcebergScanFixtureWithRows(t, warehouse, ids, titles, valid)
	objects := make(map[string][]byte)
	put := func(name string, contents []byte) string {
		location := root + "/" + name
		parsed, err := url.Parse(location)
		require.NoError(t, err)
		objects["/"+parsed.Host+parsed.Path] = contents
		return location
	}

	writeSnapshot := func(source *table.Table, snapshotID int64, parent *int64) table.Snapshot {
		files, err := source.Scan().PlanFiles(t.Context())
		require.NoError(t, err)
		require.Len(t, files, int(snapshotID)+1)
		sequence := snapshotID
		snapshot := *source.CurrentSnapshot()
		snapshot.SnapshotID, snapshot.SequenceNumber = snapshotID, sequence
		snapshot.ParentSnapshotID = parent
		spec, schema := source.Spec(), source.Schema()
		entries := make([]iceberg.ManifestEntry, 0, len(files))
		for i, task := range files {
			file := task.File
			local, err := url.Parse(file.FilePath())
			require.NoError(t, err)
			data, err := os.ReadFile(local.Path)
			require.NoError(t, err)
			location := put(fmt.Sprintf("data/%d-%d.parquet", snapshotID, i), data)
			builder, err := iceberg.NewDataFileBuilder(spec, iceberg.EntryContentData, location, iceberg.ParquetFile,
				file.Partition(), nil, nil, file.Count(), int64(len(data)))
			require.NoError(t, err)
			entries = append(entries, iceberg.NewManifestEntryBuilder(iceberg.EntryStatusADDED, &snapshot.SnapshotID, builder.Build()).Build())
		}
		var manifest, list bytes.Buffer
		manifestName := fmt.Sprintf("metadata/manifest-%d.avro", snapshotID)
		manifestFile, err := iceberg.WriteManifest(root+"/"+manifestName, &manifest, 2, spec, schema, snapshotID, entries)
		require.NoError(t, err)
		put(manifestName, manifest.Bytes())
		require.NoError(t, iceberg.WriteManifestList(2, &list, snapshotID, parent, &sequence, 0, []iceberg.ManifestFile{manifestFile}))
		snapshot.ManifestList = put(fmt.Sprintf("metadata/snapshot-%d.avro", snapshotID), list.Bytes())

		return snapshot
	}
	spec, schema := first.Spec(), first.Schema()
	base, err := table.NewMetadata(schema, &spec, table.UnsortedSortOrder, root, iceberg.Properties{"format-version": "2"})
	require.NoError(t, err)
	withSnapshot := func(base table.Metadata, snapshot table.Snapshot) table.Metadata {
		builder, err := table.MetadataBuilderFromBase(base, "")
		require.NoError(t, err)
		require.NoError(t, builder.AddSnapshot(&snapshot))
		require.NoError(t, builder.SetSnapshotRef(table.MainBranch, snapshot.SnapshotID, table.BranchRef))
		metadata, err := builder.Build()
		require.NoError(t, err)
		return metadata
	}
	firstSnapshot := writeSnapshot(first, 1, nil)
	before := withSnapshot(base, firstSnapshot)
	if !includeSecond {
		return objects, before, nil
	}
	after := withSnapshot(before, writeSnapshot(second, 2, &firstSnapshot.SnapshotID))
	return objects, before, after
}
