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
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/hadoop"
	"github.com/apache/iceberg-go/table"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/auth"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

func TestNativeRollup(t *testing.T) {
	tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
	tk.MustExec("use test")
	tk.MustExec("create table rollup_values (a int, b int)")
	tk.MustExec("insert into rollup_values values (1,10),(1,10),(1,null),(2,10)")

	tk.MustQuery("select a,b,grouping(a,b),count(*) from rollup_values group by a,b with rollup").
		Sort().Check(testkit.Rows(
		"1 10 0 2",
		"1 <nil> 0 1",
		"1 <nil> 1 3",
		"2 10 0 1",
		"2 <nil> 1 1",
		"<nil> <nil> 3 4",
	))
	tk.MustQuery("select a,count(*) from rollup_values group by a,a with rollup").
		Sort().Check(testkit.Rows("1 3", "1 3", "2 1", "2 1", "<nil> 4"))
}

func TestIcebergStreamingSQL(t *testing.T) {
	defer config.RestoreFunc()()
	warehouse := (&url.URL{Scheme: "file", Path: t.TempDir()}).String()
	before, after := makeIcebergScanFixture(t, warehouse)
	var loads atomic.Int64
	var publishOnLoad atomic.Bool
	var current atomic.Pointer[table.Table]
	current.Store(before)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/config":
			fmt.Fprint(w, `{"defaults":{},"overrides":{}}`)
		case "/v1/namespaces/analytics/tables":
			fmt.Fprint(w, `{"identifiers":[{"namespace":["analytics"],"name":"orders"}]}`)
		case "/v1/namespaces/analytics/tables/orders":
			loads.Add(1)
			tbl := current.Load()
			// Publish the new snapshot while replying with the snapshot this request resolved.
			if publishOnLoad.Swap(false) {
				current.Store(after)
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
	store := createStoreWithIcebergCatalogs(t,
		model.IcebergCatalogInfo{Name: pmodel.NewCIStr("lake"), URI: server.URL, DataRoot: warehouse},
	)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set tidb_init_chunk_size=2, tidb_max_chunk_size=32")
	tk.MustExec("create table native_ids (id bigint primary key, name varchar(20))")
	tk.MustExec("insert into native_ids values (1,'first'), (2,'second'), (99,'missing')")
	tk.MustExec("set tidb_enable_non_prepared_plan_cache = on, tidb_enable_prepared_plan_cache = on")
	tk.MustQuery("select id, title from lake.analytics.orders order by id").Check(testkit.Rows("1 red", "2 <nil>"))
	tk.MustQuery("select count(*) from lake.analytics.orders").Check(testkit.Rows("2"))
	tk.MustQuery("select id, grouping(id), count(*) from lake.analytics.orders group by id with rollup").
		Sort().Check(testkit.Rows("1 0 1", "2 0 1", "<nil> 1 2"))
	streamCount := "select /*+ STREAM_AGG() */ count(*) from lake.analytics.orders"
	tk.MustQuery(streamCount).Check(testkit.Rows("2"))
	streamCountPlan := tk.MustQuery("explain analyze " + streamCount).String()
	require.Contains(t, streamCountPlan, "StreamAgg")
	require.Contains(t, streamCountPlan, "metadata_count: true, data_files_opened: 0")
	minPlan := tk.MustQuery("explain analyze select min(id) from lake.analytics.orders").String()
	tk.MustQuery("select min(id) from lake.analytics.orders").Check(testkit.Rows("1"))
	require.Contains(t, minPlan, "metadata_aggregate: true")
	require.Contains(t, minPlan, "data_files_opened: 0")
	maxPlan := tk.MustQuery("explain analyze select max(id) from lake.analytics.orders").String()
	tk.MustQuery("select max(id) from lake.analytics.orders").Check(testkit.Rows("2"))
	require.Contains(t, maxPlan, "metadata_aggregate: true")
	require.Contains(t, maxPlan, "data_files_opened: 0")
	countColumnPlan := tk.MustQuery("explain analyze select count(id) from lake.analytics.orders").String()
	tk.MustQuery("select count(id) from lake.analytics.orders").Check(testkit.Rows("2"))
	require.Contains(t, countColumnPlan, "metadata_aggregate: true")
	require.Contains(t, countColumnPlan, "data_files_opened: 0")
	countNullablePlan := tk.MustQuery("explain analyze select count(title) from lake.analytics.orders").String()
	tk.MustQuery("select count(title) from lake.analytics.orders").Check(testkit.Rows("1"))
	require.NotContains(t, countNullablePlan, "metadata_aggregate: true")
	filteredMinPlan := tk.MustQuery("explain analyze select min(id) from lake.analytics.orders where id > 1").String()
	tk.MustQuery("select min(id) from lake.analytics.orders where id > 1").Check(testkit.Rows("2"))
	require.NotContains(t, filteredMinPlan, "metadata_aggregate: true")
	tk.MustQuery("select title from lake.analytics.orders where id = 2").Check(testkit.Rows("<nil>"))
	plan := fmt.Sprint(tk.MustQuery("explain select title from lake.analytics.orders where id = 2").Rows())
	require.Regexp(t, `TableRangeScan_[0-9]+ \[iceberg\]`, plan)
	require.Contains(t, plan, "file filter:")
	full := fmt.Sprint(tk.MustQuery("explain analyze select title from lake.analytics.orders").Rows())
	pruned := fmt.Sprint(tk.MustQuery("explain analyze select title from lake.analytics.orders where id = 2").Rows())
	require.Regexp(t, `TableFullScan_[0-9]+ \[iceberg\]`, full)
	require.Contains(t, full, "files: 2")
	require.Regexp(t, `TableRangeScan_[0-9]+ \[iceberg\]`, pruned)
	require.Contains(t, pruned, "files: 1")
	require.Contains(t, pruned, "peak_arrow_bytes:")
	tk.MustQuery("select id from lake.analytics.orders where id IN (1,99)").Check(testkit.Rows("1"))
	require.NotContains(t, tk.MustQuery("explain select id from lake.analytics.orders where id IN (1,99)").String(), "file filter:")
	residual := tk.MustQuery("explain format='brief' select id from lake.analytics.orders where id > 1").String()
	require.Contains(t, residual, "TableFullScan [iceberg]")
	require.NotContains(t, residual, "file filter:")
	jsonPlan := tk.MustQuery("explain format='tidb_json' select id from lake.analytics.orders where id = 2").String()
	require.Regexp(t, `TableRangeScan_[0-9]+ \[iceberg\]`, jsonPlan)
	dotPlan := tk.MustQuery("explain format='dot' select * from lake.analytics.orders").String()
	require.Regexp(t, `digraph "TableFullScan_[0-9]+ \[iceberg\]" \{`, dotPlan)
	joinPlan := tk.MustQuery("explain format='brief' select /*+ HASH_JOIN(o,n) */ o.title, n.name from lake.analytics.orders o join native_ids n on o.id = n.id").String()
	require.Contains(t, joinPlan, "HashJoin")
	require.Contains(t, joinPlan, "[iceberg]")
	require.Contains(t, joinPlan, "est_partition_ndv(id):2")
	tk.MustQuery("select o.title, n.name from lake.analytics.orders as o join native_ids as n on o.id = n.id order by n.id").
		Check(testkit.Rows("red first", "<nil> second"))
	require.Len(t, tk.MustQuery("select id from lake.analytics.orders limit 1").Rows(), 1)
	checkIcebergHashJoinFilter(t, tk)
	tk.MustContainErrMsg("show iceberg files from test.native_ids", "requires an Iceberg table")
	tk.MustContainErrMsg("show iceberg partitions from test.native_ids for version as of 1", "requires an external table")

	loads.Store(0)
	publishOnLoad.Store(true)
	tk.MustQuery("select a.id, b.id from lake.analytics.orders a join lake.analytics.orders b on a.id = b.id order by a.id").
		Check(testkit.Rows("1 1", "2 2"))
	require.EqualValues(t, 1, loads.Load())
	tk.MustQuery("select id from lake.analytics.orders order by id").Check(testkit.Rows("1", "2", "3"))

	currentPlan := tk.MustQuery("explain select id from lake.analytics.orders where id = 3").String()
	require.Contains(t, currentPlan, fmt.Sprintf("snapshot:%d", after.CurrentSnapshot().SnapshotID))
	historical := fmt.Sprintf("select id from lake.analytics.orders for version as of %d where id = 3", before.CurrentSnapshot().SnapshotID)
	historicalPlan := tk.MustQuery("explain analyze " + historical).String()
	require.Contains(t, historicalPlan, fmt.Sprintf("snapshot:%d", before.CurrentSnapshot().SnapshotID))
	require.Contains(t, historicalPlan, "files: 0,")
	require.NotContains(t, historicalPlan, fmt.Sprintf("snapshot:%d", after.CurrentSnapshot().SnapshotID))

	current.Store(before)
	tk.MustExec("prepare iceberg_stmt from 'select id from lake.analytics.orders where id >= ? order by id'")
	tk.MustExec("set @min_id = 2")
	loads.Store(0)
	publishOnLoad.Store(true)
	tk.MustQuery("execute iceberg_stmt using @min_id").Check(testkit.Rows("2"))
	require.EqualValues(t, 1, loads.Load())
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	tk.MustQuery("execute iceberg_stmt using @min_id").Check(testkit.Rows("2", "3"))
	require.EqualValues(t, 2, loads.Load())
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))

	tk.MustExec("set tidb_enable_cache_prepare_stmt = on")
	const binarySQL = "select id from lake.analytics.orders where id >= ? order by id"
	current.Store(before)
	tk.MustQuery(binarySQL, 2).Check(testkit.Rows("2"))
	current.Store(after)
	tk.MustQuery(binarySQL, 2).Check(testkit.Rows("2", "3"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))

	tk.MustContainErrMsg("select * from lake.analytics.orders for update", "require an autocommit SELECT")
	tk.MustExec("begin")
	tk.MustContainErrMsg("select * from lake.analytics.orders", "require an autocommit SELECT")
	tk.MustContainErrMsg("execute iceberg_stmt using @min_id", "require an autocommit SELECT")
	tk.MustExec("rollback")
	tk.MustExec("deallocate prepare iceberg_stmt")

	// Keep a small complex-SQL contract beside the basic scan checks. These
	// queries must retain ordinary TiDB semantics while the external relation
	// supplies rows and metadata.
	tk.MustQuery("with lake_rows as (select id, title from lake.analytics.orders where id > 1) select id, title from lake_rows order by id").
		Check(testkit.Rows("2 <nil>", "3 blue"))
	tk.MustQuery("select id, row_number() over (order by id) from lake.analytics.orders order by id").
		Check(testkit.Rows("1 1", "2 2", "3 3"))
	tk.MustQuery("select o.id, n.name from (select id from lake.analytics.orders where id >= 2) o join native_ids n on n.id = o.id order by o.id").
		Check(testkit.Rows("2 second"))
	tk.MustQuery("select o.id from lake.analytics.orders o where exists (select 1 from native_ids n where n.id = o.id and n.name is not null) order by o.id").
		Check(testkit.Rows("1", "2"))
}

func checkIcebergHashJoinFilter(t *testing.T, tk *testkit.TestKit) {
	t.Helper()
	tk.MustExec("create table join_keys (id bigint, grp int, title varchar(20))")
	tk.MustExec("insert into join_keys (id,grp) values (2,1), (2,1), (null,1), (99,1), (1,2)")
	tk.MustExec("insert into join_keys values (1,4,'red'), (1,4,'wrong')")
	var manyKeys []string
	for i := 1; i <= 4100; i++ {
		manyKeys = append(manyKeys, fmt.Sprintf("(%d,3)", i))
	}
	tk.MustExec("insert into join_keys (id,grp) values " + strings.Join(manyKeys, ","))
	defer tk.MustExec("set tidb_hash_join_version=default")

	const query = "select /*+ HASH_JOIN_BUILD(n) */ o.id from lake.analytics.orders o join join_keys n on o.id=n.id where n.grp=%d order by o.id"
	for _, version := range []string{"legacy", "optimized"} {
		tk.MustExec("set tidb_hash_join_version='" + version + "'")
		sparse := fmt.Sprintf(query, 1)
		tk.MustQuery(sparse).Check(testkit.Rows("2", "2"))
		plan := tk.MustQuery("explain " + sparse).String()
		require.Regexp(t, `TableRangeScan_[0-9]+ \[iceberg\]`, plan, version)
		require.Contains(t, plan, "runtime partition filter for id from HashJoin(Build)", version)
		stats := tk.MustQuery("explain analyze " + sparse).String()
		require.Contains(t, stats, "files: 1", version)
		require.Contains(t, stats, "data_files_opened: 1", version)
		require.Contains(t, stats, "runtime_pruning: applied, build_keys: 2, matched_partitions: 1", version)
		tk.MustExec("set tidb_iceberg_dynamic_pruning = off")
		require.Equal(t, plan, tk.MustQuery("explain "+sparse).String(), version)
		tk.MustQuery(sparse).Check(testkit.Rows("2", "2"))
		require.Contains(t, tk.MustQuery("explain analyze "+sparse).String(), "data_files_opened: 2", version)
		static := strings.Replace(sparse, "where n.grp=1", "where n.grp=1 and o.id=2", 1)
		require.Contains(t, tk.MustQuery("explain analyze "+static).String(), "data_files_opened: 1", version)
		tk.MustExec("set tidb_iceberg_dynamic_pruning = on")
		tk.MustExec("prepare prunable from '" + fmt.Sprintf(query, 1) + "'")
		tk.MustQuery("execute prunable").Check(testkit.Rows("2", "2"))
		tk.MustExec("update join_keys set id=1 where id=2 and grp=1")
		tk.MustQuery("execute prunable").Check(testkit.Rows("1", "1"))
		tk.MustExec("update join_keys set id=2 where id=1 and grp=1")
		tk.MustExec("deallocate prepare prunable")
		multi := "select /*+ HASH_JOIN_BUILD(n) */ q.id from (select id, title from lake.analytics.orders) q join join_keys n on q.id=n.id and q.title=n.title where n.grp=4 order by q.id"
		tk.MustQuery(multi).Check(testkit.Rows("1"))
		require.Contains(t, tk.MustQuery("explain analyze "+multi).String(), "runtime_pruning: applied", version)

		empty := fmt.Sprintf(query, 99)
		tk.MustQuery(empty).Check(testkit.Rows())
		stats = tk.MustQuery("explain analyze " + empty).String()
		require.Contains(t, stats, "files: 0, opens: 0, read_bytes: 0", version)
		require.Contains(t, stats, "runtime_pruning: empty", version)

		fallback := fmt.Sprintf(query, 3)
		tk.MustQuery(fallback).Check(testkit.Rows("1", "2"))
		stats = tk.MustQuery("explain analyze " + fallback).String()
		require.Contains(t, stats, "files: 2", version)
		require.Contains(t, stats, "fallback: build key budget", version)
	}

	outer := "select /*+ HASH_JOIN_BUILD(n) */ o.id from lake.analytics.orders o left join join_keys n on o.id=n.id and n.grp=1 order by o.id"
	tk.MustQuery(outer).Check(testkit.Rows("1", "2", "2"))
	require.NotContains(t, tk.MustQuery("explain analyze "+outer).String(), "runtime_pruning")
}

func TestIcebergCompositeJoinPruning(t *testing.T) {
	defer config.RestoreFunc()()
	ctx := context.Background()
	warehouse := (&url.URL{Scheme: "file", Path: t.TempDir()}).String()
	writer, err := hadoop.NewCatalog("fixture", warehouse, nil)
	require.NoError(t, err)
	namespace := table.Identifier{"analytics"}
	require.NoError(t, writer.CreateNamespace(ctx, namespace, nil))
	sc := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "grp", Required: true, Type: iceberg.Int64Type{}},
		iceberg.NestedField{ID: 2, Name: "id", Required: true, Type: iceberg.Int64Type{}},
		iceberg.NestedField{ID: 3, Name: "p", Required: true, Type: iceberg.Int32Type{}},
		iceberg.NestedField{ID: 4, Name: "shard", Required: true, Type: iceberg.Int32Type{}},
	)
	spec := iceberg.NewPartitionSpec(
		iceberg.PartitionField{SourceIDs: []int{3}, FieldID: 1000, Name: "p", Transform: iceberg.IdentityTransform{}},
		iceberg.PartitionField{SourceIDs: []int{4}, FieldID: 1001, Name: "shard", Transform: iceberg.IdentityTransform{}},
	)
	tbl, err := writer.CreateTable(ctx, table.Identifier{"analytics", "orders"}, sc, catalog.WithPartitionSpec(&spec))
	require.NoError(t, err)
	schema, err := table.SchemaToArrowSchema(tbl.Schema(), nil, true, false)
	require.NoError(t, err)
	builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer builder.Release()
	addPair := func(groups, ids []int64, part, shard int32) {
		builder.Field(0).(*array.Int64Builder).AppendValues(groups, nil)
		builder.Field(1).(*array.Int64Builder).AppendValues(ids, nil)
		builder.Field(2).(*array.Int32Builder).AppendValues([]int32{part, part}, nil)
		builder.Field(3).(*array.Int32Builder).AppendValues([]int32{shard, shard}, nil)
	}
	appendPartition := func() {
		rec := builder.NewRecordBatch()
		reader, err := array.NewRecordReader(schema, []arrow.RecordBatch{rec})
		rec.Release()
		require.NoError(t, err)
		tbl, err = tbl.Append(ctx, reader, nil)
		reader.Release()
		require.NoError(t, err)
	}
	// The first snapshot has ten overlapping grp values and disjoint id ranges.
	for i := range int64(10) {
		addPair([]int64{1, 1}, []int64{10*i + 1, 10*i + 2}, 1, int32(i))
	}
	appendPartition()
	require.EqualValues(t, 10, tbl.CurrentSnapshot().Summary.Properties.GetInt64("total-data-files", -1))
	firstSnapshot := tbl.CurrentSnapshot().SnapshotID
	// A second partition reverses the file distributions of the two join keys.
	for i := range int64(4) {
		addPair([]int64{10*i + 101, 10*i + 102}, []int64{901, 901}, 2, int32(i))
	}
	appendPartition()
	require.EqualValues(t, 14, tbl.CurrentSnapshot().Summary.Properties.GetInt64("total-data-files", -1))
	// The next two partitions reverse which of two different joins can skip
	// more files. Each candidate build contributes exactly one key.
	for i := range int64(8) {
		group, id := 1+i/4, 1030+i
		addPair([]int64{group, group}, []int64{id, id}, 3, int32(i))
		group, id = 100+i, 2030+i/4
		addPair([]int64{group, group}, []int64{id, id}, 4, int32(i))
	}
	appendPartition()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/config":
			fmt.Fprint(w, `{"defaults":{},"overrides":{}}`)
		case "/v1/namespaces/analytics/tables":
			fmt.Fprint(w, `{"identifiers":[{"namespace":["analytics"],"name":"orders"}]}`)
		case "/v1/namespaces/analytics/tables/orders":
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
	store := createStoreWithIcebergCatalogs(t,
		model.IcebergCatalogInfo{Name: pmodel.NewCIStr("lake"), URI: server.URL, DataRoot: warehouse},
	)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table dim_keys (n bigint primary key, grp bigint, id bigint, active int)")
	tk.MustExec("create table dim_one (n bigint primary key)")
	tk.MustExec("create table dim_two (n bigint primary key)")
	values := make([]string, 0, 12)
	for i := range 10 {
		values = append(values, fmt.Sprintf("(%d,1,%d,%d)", i, 10*i+1, i%4))
	}
	// Same id with the wrong grp ensures both equalities are still enforced.
	values = append(values, "(10,2,41,4)", "(11,111,901,5)")
	tk.MustExec("insert into dim_keys values " + strings.Join(values, ","))
	tk.MustExec("insert into dim_one values (4),(10)")
	tk.MustExec("insert into dim_two values (4),(10)")
	tk.MustExec("create table no_stats like dim_keys")
	tk.MustExec("insert into no_stats select * from dim_keys")
	tk.MustExec("update dim_keys set active=4 where n=4")
	tk.MustExec("analyze table dim_keys, dim_one, dim_two all columns")

	lake := fmt.Sprintf("lake.analytics.orders for version as of %d as o", firstSnapshot)
	conditions := []string{"o.grp=d.grp and o.id=d.id", "o.id=d.id and o.grp=d.grp"}
	for _, mode := range []struct {
		cost int
		hash string
	}{{1, "legacy"}, {2, "optimized"}} {
		tk.MustExec(fmt.Sprintf("set tidb_cost_model_version=%d, tidb_hash_join_version='%s'", mode.cost, mode.hash))
		for _, shape := range []struct{ hint, joins string }{
			{"HASH_JOIN_BUILD(d)", ""},
			{"LEADING(o,d,x,y) HASH_JOIN_BUILD(d)", " join dim_one x on x.n=d.n join dim_two y on y.n=x.n"},
		} {
			for _, static := range []string{"", " and o.p=1"} {
				for _, cond := range conditions {
					query := "select /*+ " + shape.hint + " */ o.id from " + lake +
						" join dim_keys d on " + cond + shape.joins + " where d.active=4" + static
					tk.MustQuery(query).Check(testkit.Rows("41"))
					plan := tk.MustQuery("explain analyze " + query).String()
					require.Contains(t, plan, "runtime file metrics filter for id from HashJoin(Build)", query)
					require.Contains(t, plan, "est_saved_files:", query)
					require.Contains(t, plan, "data_files_opened: 1,", query)
				}
			}
		}
	}

	for _, cond := range conditions {
		query := "select o.grp from lake.analytics.orders as o join dim_keys d on " + cond + " where d.active=5 and o.p=2"
		tk.MustQuery(query).Check(testkit.Rows("111"))
		plan := tk.MustQuery("explain analyze " + query).String()
		require.Contains(t, plan, "runtime file metrics filter for grp from HashJoin(Build)", query)
		require.Contains(t, plan, "data_files_opened: 1,", query)
	}

	dense := "select /*+ HASH_JOIN_BUILD(d) */ count(*) from " + lake + " join dim_keys d on " + conditions[0]
	tk.MustQuery(dense).Check(testkit.Rows("10"))
	require.Contains(t, tk.MustQuery("explain analyze "+dense).String(), "data_files_opened: 10,")
	for _, cond := range conditions {
		unknown := "select /*+ HASH_JOIN_BUILD(d) */ o.id from " + lake + " join no_stats d on " + cond + " where d.n=4"
		tk.MustQuery(unknown).Check(testkit.Rows("41"))
		plan := tk.MustQuery("explain analyze " + unknown).String()
		require.Contains(t, plan, "runtime file metrics filter for grp from HashJoin(Build)", unknown)
		require.NotContains(t, plan, "est_saved_files:", unknown)
	}

	t.Run("default four-table order", func(t *testing.T) {
		tk.MustExec("insert ignore into dim_one select n from dim_keys")
		tk.MustExec("insert ignore into dim_two select n from dim_keys")
		tk.MustExec("analyze table dim_one, dim_two all columns")
		for _, tc := range []struct {
			name, dimension, filter, count string
			files                          int
		}{
			{"sparse", "dim_keys", " and d.active=4", "1", 1},
			{"dense", "dim_keys", "", "10", 10},
			{"missing stats", "no_stats", " and d.n=4", "1", 10},
		} {
			query := "select count(*) from " + lake + " join " + tc.dimension + " d on " + conditions[0] +
				" join dim_one x on x.n=d.n join dim_two y on y.n=x.n where o.p=1" + tc.filter
			tk.MustQuery(query).Check(testkit.Rows(tc.count))
			plan := tk.MustQuery("explain analyze " + query).String()
			require.Contains(t, plan, fmt.Sprintf("data_files_opened: %d,", tc.files), tc.name)
		}
	})

	t.Run("first lake join with better pruning", func(t *testing.T) {
		tk.MustExec("create table reorder_groups (id bigint primary key, market bigint, index(market))")
		tk.MustExec("create table reorder_keys (id bigint primary key, selector bigint, band bigint, index(selector))")
		tk.MustExec("create table reorder_bands (id bigint primary key)")
		tk.MustExec("insert into reorder_groups values (1,1),(2,2),(100,100),(101,101),(102,102),(103,103),(104,104),(105,105),(106,106),(107,107)")
		tk.MustExec("insert into reorder_keys values (1030,30,1),(1031,31,2),(1032,32,3),(1033,33,4),(1034,34,5),(1035,35,6),(1036,36,7),(1037,37,8),(2030,40,1),(2031,41,2)")
		tk.MustExec("insert into reorder_bands values (1),(2),(3),(4),(5),(6),(7),(8)")
		tk.MustExec("analyze table reorder_groups, reorder_keys, reorder_bands all columns")
		const selectRows = "select count(*), sum(o.id) from lake.analytics.orders o"
		const groupJoin = " join reorder_groups s on o.grp=s.id"
		const keyJoin = " join reorder_keys c on o.id=c.id"
		const bandJoin = " join reorder_bands b on c.band=b.id"
		for _, tc := range []struct{ sql, result, key string }{
			{selectRows + groupJoin + keyJoin + bandJoin + " where o.p=3 and s.market=1 and c.selector=32", "2 2064", "id"},
			{selectRows + keyJoin + groupJoin + bandJoin + " where o.p=4 and s.market=104 and c.selector=41", "2 4062", "grp"},
		} {
			tk.MustQuery(tc.sql).Check(testkit.Rows(tc.result))
			plan := tk.MustQuery("explain analyze " + tc.sql).String()
			require.Contains(t, plan, "runtime file metrics filter for "+tc.key+" from HashJoin(Build)", tc.sql)
			require.Contains(t, plan, "data_files_opened: 1,", tc.sql)
		}
	})
}

func makeIcebergScanFixture(t testing.TB, warehouse string) (*table.Table, *table.Table) {
	t.Helper()
	return makeIcebergScanFixtureWithRows(t, warehouse, []int64{1, 2}, []string{"red", ""}, []bool{true, false})
}

func makeIcebergScanFixtureWithRows(t testing.TB, warehouse string, ids []int64, titles []string, valid []bool) (*table.Table, *table.Table) {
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
	before := appendRows(created, ids, titles, valid)
	after := appendRows(before, []int64{3}, []string{"blue"}, nil)
	return before, after
}

// The file-backed scan fixtures use the published catalog metadata directly.
// The HTTPS/S3 Catalog DDL is covered separately by TestIcebergSQLManagedCatalog.
func createStoreWithIcebergCatalogs(t *testing.T, catalogs ...model.IcebergCatalogInfo) kv.Storage {
	t.Helper()
	store, dom := testkit.CreateMockStoreAndDomain(t)
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnDDL)
	require.NoError(t, kv.RunInNewTxn(ctx, store, true, func(_ context.Context, txn kv.Transaction) error {
		m := meta.NewMutator(txn)
		for _, catalog := range catalogs {
			version, err := m.GenSchemaVersion()
			if err != nil {
				return err
			}
			catalog.Version, catalog.SourceID = version, version
			if err := m.PutIcebergCatalog(&catalog); err != nil {
				return err
			}
			if err := m.SetSchemaDiff(&model.SchemaDiff{Version: version, Type: model.ActionIcebergCatalog}); err != nil {
				return err
			}
		}
		return nil
	}))
	require.NoError(t, dom.Reload())
	return store
}

func TestIcebergQualifiedHistorySQL(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(c *config.Config) {
		c.Iceberg = config.IcebergCatalog{}
	})
	t.Setenv("TIDB_ICEBERG_CATALOG_TOKEN", "startup-catalog-only")
	warehouse := (&url.URL{Scheme: "file", Path: t.TempDir()}).String()
	before, after := makeIcebergScanFixture(t, warehouse)
	var current atomic.Pointer[table.Table]
	current.Store(before)
	var loads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.Header.Get("Authorization") != "" {
			t.Error("unconfigured Catalog must receive read-only requests without credentials")
			http.Error(w, "unexpected request", http.StatusForbidden)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/config":
			fmt.Fprint(w, `{"defaults":{},"overrides":{}}`)
		case "/v1/namespaces/analytics/tables":
			fmt.Fprint(w, `{"identifiers":[{"namespace":["analytics"],"name":"orders"}]}`)
		case "/v1/namespaces/analytics/tables/orders":
			loads.Add(1)
			writeIcebergTable(w, current.Load())
		default:
			w.WriteHeader(http.StatusNotFound)
			fmt.Fprint(w, `{"error":{"type":"NoSuchTableException","message":"table does not exist","code":404}}`)
		}
	}))
	defer server.Close()
	store := createStoreWithIcebergCatalogs(t,
		model.IcebergCatalogInfo{Name: pmodel.NewCIStr("lake"), URI: server.URL, DataRoot: warehouse},
		model.IcebergCatalogInfo{Name: pmodel.NewCIStr("wrong_root"), URI: server.URL, DataRoot: warehouse + "/wrong-prefix"},
	)
	admin := testkit.NewTestKit(t, store)
	require.NoError(t, admin.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "localhost"}, nil, nil, nil))
	admin.MustExec("create database sales")
	admin.MustExec("create table test.orders_ext (id bigint primary key)")
	admin.MustExec("insert into test.orders_ext values (2),(9)")
	admin.MustExec("create user 'reader'@'%'")
	admin.MustExec("grant create on sales.* to 'reader'@'%'")
	reader := testkit.NewTestKit(t, store)
	require.NoError(t, reader.Session().Auth(&auth.UserIdentity{Username: "reader", Hostname: "%"}, nil, nil, nil))

	admin.MustContainErrMsg("desc absent.analytics.orders", "does not exist")
	admin.MustContainErrMsg("desc lake.analytics.missing", "doesn't exist")
	admin.MustContainErrMsg("desc wrong_root.analytics.orders", "outside the configured data-root")
	admin.MustQuery("show full tables from lake.analytics").Check(testkit.Rows("orders BASE TABLE"))
	admin.MustQuery("desc lake.analytics.orders").Check(testkit.Rows("id bigint(20) NO  <nil> ", "title longtext YES  <nil> "))
	admin.MustQuery("select * from lake.analytics.orders order by id").Check(testkit.Rows("1 red", "2 <nil>"))
	plan := admin.MustQuery("explain analyze select title from lake.analytics.orders where id = 1")
	require.Regexp(t, `TableRangeScan_[0-9]+ \[iceberg\]`, plan.String())
	require.Contains(t, plan.String(), "files: 1")
	require.Regexp(t, `read_bytes: [1-9][0-9]*`, plan.String())
	admin.MustQuery("select n.id from test.orders_ext n join lake.analytics.orders e on e.id = n.id").Check(testkit.Rows("2"))
	admin.MustQuery("select id from test.orders_ext order by id").Check(testkit.Rows("2", "9"))

	old := before.CurrentSnapshot()
	newest := after.CurrentSnapshot()
	snapshotRow := func(snap *table.Snapshot, current int) string {
		return fmt.Sprintf("%d|%s|append|%d", snap.SnapshotID, time.UnixMilli(snap.TimestampMs).UTC().Format("2006-01-02 15:04:05.000"), current)
	}
	olderRow, latestRow := snapshotRow(old, 0), snapshotRow(newest, 1)
	expectedSnapshots := testkit.RowsWithSep("|", latestRow, olderRow)
	if newest.TimestampMs == old.TimestampMs && newest.SnapshotID < old.SnapshotID {
		expectedSnapshots = testkit.RowsWithSep("|", olderRow, latestRow)
	}
	const showSnapshots = "show snapshots from lake.analytics.orders"
	admin.MustExec("prepare list_snapshots from '" + showSnapshots + "'")
	admin.MustQuery("execute list_snapshots").Check(testkit.RowsWithSep("|", snapshotRow(old, 1)))

	current.Store(after)
	admin.MustQuery("execute list_snapshots").Check(expectedSnapshots)
	admin.MustExec("deallocate prepare list_snapshots")
	admin.MustQuery("select id from lake.analytics.orders order by id").Check(testkit.Rows("1", "2", "3"))
	historical := fmt.Sprintf("select id from lake.analytics.orders for version as of %d order by id", old.SnapshotID)
	admin.MustQuery(historical).Check(testkit.Rows("1", "2"))
	admin.MustQuery(fmt.Sprintf("select id from lake.analytics.orders for version as of '%d' where id > 1", old.SnapshotID)).
		Check(testkit.Rows("2"))
	admin.MustContainErrMsg("select * from lake.analytics.orders for version as of 0", "positive 64-bit snapshot ID")
	missingSnapshot := int64(1)
	for after.SnapshotByID(missingSnapshot) != nil {
		missingSnapshot++
	}
	admin.MustContainErrMsg(fmt.Sprintf("select * from lake.analytics.orders for version as of %d", missingSnapshot), "does not exist")
	admin.MustContainErrMsg("show snapshots from test.orders_ext", "requires an external table")
	admin.MustContainErrMsg("select * from test.orders_ext for version as of 1", "requires an external table")
	admin.MustContainErrMsg("insert into test.orders_ext "+historical, "requires a read-only SELECT")
	loadsBeforeJoin := loads.Load()
	admin.MustQuery(fmt.Sprintf("select n.id, o.id from lake.analytics.orders for version as of %d o right join lake.analytics.orders for version as of %d n on n.id = o.id order by n.id", old.SnapshotID, newest.SnapshotID)).
		Check(testkit.Rows("1 1", "2 2", "3 <nil>"))
	require.EqualValues(t, 1, loads.Load()-loadsBeforeJoin)
	admin.MustGetErrCode("insert into lake.analytics.orders values (9,'foreign')", mysql.ErrParse)
	admin.MustContainErrMsg("insert into test.orders_ext select id from lake.analytics.orders", "read-only")
	admin.MustContainErrMsg("update lake.analytics.orders set title = 'foreign'", "read-only")
	admin.MustGetErrCode("delete from lake.analytics.orders where id = 1", mysql.ErrParse)
	admin.MustGetErrCode("alter table lake.analytics.orders add column extra int", mysql.ErrParse)
	admin.MustGetErrCode("rename table lake.analytics.orders to sales.renamed", mysql.ErrParse)
	admin.MustGetErrCode("truncate table lake.analytics.orders", mysql.ErrParse)
	admin.MustGetErrCode("create table sales.copy like lake.analytics.orders", mysql.ErrParse)

	reader.MustGetErrCode("select * from lake.analytics.orders", mysql.ErrTableaccessDenied)
	reader.MustGetErrCode("prepare denied from 'select * from lake.analytics.orders'", mysql.ErrTableaccessDenied)
	const showFiles = "show iceberg files from lake.analytics.orders"
	const showPartitions = "show iceberg partitions from lake.analytics.orders"
	reader.MustGetErrCode(showFiles, mysql.ErrTableaccessDenied)
	reader.MustGetErrCode(showPartitions+" for version as of 123", mysql.ErrTableaccessDenied)
	reader.MustGetErrCode(showSnapshots, mysql.ErrTableaccessDenied)
	reader.MustGetErrCode(historical, mysql.ErrTableaccessDenied)
	admin.MustExec("grant select on lake.analytics.orders to 'reader'@'%'")
	reader.MustQuery("select count(*) from lake.analytics.orders").Check(testkit.Rows("3"))
	reader.MustExec("prepare reader_stmt from 'select count(*) from lake.analytics.orders'")
	reader.MustQuery("execute reader_stmt").Check(testkit.Rows("3"))
	reader.MustQuery("show tables from lake.analytics").Check(testkit.Rows("orders"))
	reader.MustQuery(showSnapshots).Check(expectedSnapshots)
	require.NotEmpty(t, reader.MustQuery(showFiles).Rows())
	require.NotEmpty(t, reader.MustQuery(showPartitions).Rows())
	reader.MustContainErrMsg(showFiles+" for version as of 999999999", "does not exist")

	reader.MustExec("prepare reader_snapshots from '" + showSnapshots + "'")
	reader.MustQuery(historical).Check(testkit.Rows("1", "2"))
	admin.MustExec("revoke select on lake.analytics.orders from 'reader'@'%'")
	reader.MustGetErrCode("select * from lake.analytics.orders", mysql.ErrTableaccessDenied)
	reader.MustGetErrCode("execute reader_stmt", mysql.ErrTableaccessDenied)
	reader.MustGetErrCode("execute reader_snapshots", mysql.ErrTableaccessDenied)
	reader.MustGetErrCode(showFiles, mysql.ErrTableaccessDenied)
	reader.MustGetErrCode(showPartitions, mysql.ErrTableaccessDenied)

	admin.MustExec("grant select on lake.analytics.orders to 'reader'@'%'")
	reader.MustQuery("execute reader_stmt").Check(testkit.Rows("3"))
	reader.MustExec("deallocate prepare reader_stmt")

	replacement, _ := makeIcebergScanFixture(t, warehouse+"/replacement")
	current.Store(replacement)
	reader.MustGetErrCode("select * from lake.analytics.orders", mysql.ErrTableaccessDenied)
	admin.MustQuery("select count(*) from lake.analytics.orders").Check(testkit.Rows("2"))
}

func TestIcebergQueryFailures(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(c *config.Config) { c.Iceberg = config.IcebergCatalog{} })
	dir := t.TempDir()
	warehouse := (&url.URL{Scheme: "file", Path: dir}).String()
	before, _ := makeIcebergScanFixture(t, warehouse)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/config":
			fmt.Fprint(w, `{"defaults":{},"overrides":{}}`)
		case "/v1/namespaces/analytics/tables":
			fmt.Fprint(w, `{"identifiers":[{"namespace":["analytics"],"name":"orders"}]}`)
		case "/v1/namespaces/analytics/tables/orders":
			writeIcebergTable(w, before)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	store := createStoreWithIcebergCatalogs(t,
		model.IcebergCatalogInfo{Name: pmodel.NewCIStr("lake"), URI: server.URL, DataRoot: warehouse},
	)
	tk := testkit.NewTestKit(t, store)
	require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "localhost"}, nil, nil, nil))
	const query = "select id from lake.analytics.orders"

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rs, err := tk.Exec(query)
	require.NoError(t, err)
	t.Cleanup(func() {
		if rs != nil {
			_ = rs.Close()
		}
	})
	batch := rs.NewChunk(nil)
	batch.SetRequiredRows(1, batch.RequiredRows())
	require.NoError(t, rs.Next(ctx, batch))
	require.Equal(t, 1, batch.NumRows())
	cancel()
	require.ErrorIs(t, rs.Next(ctx, batch), context.Canceled)
	require.NoError(t, rs.Close())
	rs = nil
	requireNoIcebergFilesOpen(t, dir)

	verify := func() { tk.MustQuery(query).Sort().Check(testkit.Rows("1", "2")) }
	verify()
	scan := before.Scan()
	tasks, err := scan.PlanFiles(context.Background())
	require.NoError(t, err)
	require.NoError(t, scan.Close())
	require.Len(t, tasks, 2)
	missing, err := url.Parse(tasks[0].File.FilePath())
	require.NoError(t, err)
	require.NoError(t, os.Rename(missing.Path, missing.Path+".missing"))
	err = tk.QueryToErr(query)
	require.ErrorContains(t, err, "Iceberg scan could not read files")
	require.NotContains(t, err.Error(), dir)
	requireNoIcebergFilesOpen(t, dir)
	require.NoError(t, os.Rename(missing.Path+".missing", missing.Path))
	verify()
}

func requireNoIcebergFilesOpen(t *testing.T, dir string) {
	t.Helper()
	if runtime.GOOS != "linux" {
		return
	}
	fds, err := os.ReadDir("/proc/self/fd")
	require.NoError(t, err)
	for _, fd := range fds {
		target, err := os.Readlink(filepath.Join("/proc/self/fd", fd.Name()))
		if os.IsNotExist(err) {
			continue
		}
		require.NoError(t, err)
		require.NotEqual(t, dir, target, "Iceberg data root is still open")
		require.False(t, strings.HasPrefix(target, dir+string(filepath.Separator)), "Iceberg file is still open: %s", target)
	}
}

func TestIcebergAuthenticatedCatalogSQL(t *testing.T) {
	defer config.RestoreFunc()()
	const originalToken = "original-fixture-token"
	const rotatedToken = "rotated-fixture-token"
	t.Setenv("TIDB_ICEBERG_CATALOG_TOKEN", "startup-catalog-only")
	warehouse := (&url.URL{Scheme: "file", Path: t.TempDir()}).String()
	source, _ := makeIcebergScanFixture(t, warehouse)
	var expectedToken atomic.Value
	expectedToken.Store(originalToken)
	var requests atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.Method != http.MethodGet {
			http.Error(w, "unexpected method", http.StatusMethodNotAllowed)
			return
		}
		base, route, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
		var authorization string
		switch base {
		case "secured":
			authorization = "Bearer " + expectedToken.Load().(string)
		case "secured-public":
		default:
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if r.Header.Get("Authorization") != authorization {
			w.WriteHeader(http.StatusUnauthorized)
			fmt.Fprint(w, `{"error":{"type":"NotAuthorizedException","message":"fixture-private-message","code":401}}`)
			return
		}
		switch route {
		case "v1/config":
			fmt.Fprint(w, `{"defaults":{},"overrides":{}}`)
		case "v1/namespaces/analytics/tables":
			fmt.Fprint(w, `{"identifiers":[{"namespace":["analytics"],"name":"orders"}]}`)
		case "v1/namespaces/analytics/tables/orders":
			writeIcebergTable(w, source)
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
	catalogURI := server.URL + "/secured"
	tokenPath := filepath.Join(t.TempDir(), "catalog-token")
	config.UpdateGlobal(func(c *config.Config) {
		c.Iceberg = config.IcebergCatalog{AuthProfiles: map[string]config.IcebergCatalogAuthProfile{
			"secured": {URI: catalogURI + "/", TokenFile: tokenPath},
		}}
	})
	require.NoError(t, config.GetGlobalConfig().Iceberg.Valid())

	store := createStoreWithIcebergCatalogs(t,
		model.IcebergCatalogInfo{Name: pmodel.NewCIStr("secured_lake"), URI: catalogURI, DataRoot: warehouse, AuthProfile: "secured"},
		model.IcebergCatalogInfo{Name: pmodel.NewCIStr("public_lake"), URI: server.URL + "/secured-public", DataRoot: warehouse},
	)
	admin := testkit.NewTestKit(t, store)
	require.NoError(t, admin.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "localhost"}, nil, nil, nil))
	const query = "select id from secured_lake.analytics.orders order by id"
	err := admin.ExecToErr(query)
	require.ErrorContains(t, err, "token file could not be read")
	require.NotContains(t, err.Error(), tokenPath)
	require.NoError(t, os.WriteFile(tokenPath, []byte(" \n"), 0600))
	admin.MustContainErrMsg(query, "token file is empty")
	require.Zero(t, requests.Load())

	replaceTokenFile := func(token string) {
		replacement := tokenPath + ".next"
		require.NoError(t, os.WriteFile(replacement, []byte(token+"\n"), 0600))
		require.NoError(t, os.Rename(replacement, tokenPath))
	}
	replaceTokenFile(originalToken)
	admin.MustQuery(query).Check(testkit.Rows("1", "2"))

	expectedToken.Store(rotatedToken)
	err = admin.ExecToErr(query)
	require.ErrorContains(t, err, "Iceberg REST Catalog connect failed")
	require.NotContains(t, err.Error(), "fixture-private-message")
	require.NotContains(t, err.Error(), originalToken)
	replaceTokenFile(rotatedToken)
	admin.MustQuery(query).Check(testkit.Rows("1", "2"))
	showCreate := admin.MustQuery("show create catalog secured_lake").Rows()[0][1].(string)
	require.Contains(t, showCreate, "`AUTH_PROFILE` = 'secured'")
	require.NotContains(t, showCreate, tokenPath)
	require.NotContains(t, showCreate, rotatedToken)

	require.NoError(t, os.Remove(tokenPath))
	admin.MustQuery("select id from public_lake.analytics.orders order by id").Check(testkit.Rows("1", "2"))
}

func TestIcebergQualifiedCatalogSQL(t *testing.T) {
	warehouse := (&url.URL{Scheme: "file", Path: t.TempDir()}).String()
	before, after := makeIcebergScanFixture(t, warehouse)
	var current atomic.Pointer[table.Table]
	current.Store(before)
	startCatalog := func(load func() *table.Table) *httptest.Server {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/v1/config":
				fmt.Fprint(w, `{"defaults":{},"overrides":{}}`)
			case "/v1/namespaces":
				fmt.Fprint(w, `{"namespaces":[["sales"],["hidden"]]}`)
			case "/v1/namespaces/sales/tables":
				fmt.Fprint(w, `{"identifiers":[{"namespace":["sales"],"name":"orders"}]}`)
			case "/v1/namespaces/hidden/tables":
				fmt.Fprint(w, `{"identifiers":[]}`)
			case "/v1/namespaces/sales/tables/orders":
				writeIcebergTable(w, load())
			default:
				http.NotFound(w, r)
			}
		}))
		t.Cleanup(server.Close)
		return server
	}
	a := startCatalog(current.Load)
	b := startCatalog(func() *table.Table { return after })
	store := createStoreWithIcebergCatalogs(t,
		model.IcebergCatalogInfo{Name: pmodel.NewCIStr("lake_a"), URI: a.URL, DataRoot: warehouse},
		model.IcebergCatalogInfo{Name: pmodel.NewCIStr("lake_b"), URI: b.URL, DataRoot: warehouse},
		// The same backing Catalog also needs its own authorization.
		model.IcebergCatalogInfo{Name: pmodel.NewCIStr("lake_c"), URI: a.URL, DataRoot: warehouse},
	)
	admin := testkit.NewTestKit(t, store)
	require.NoError(t, admin.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "localhost"}, nil, nil, nil))
	admin.MustExec("create database sales")
	admin.MustExec("create table sales.orders (id bigint primary key)")
	admin.MustExec("insert into sales.orders values (1),(2),(3)")
	admin.MustExec("create user lake_reader")
	admin.MustExec("create role lake_role")
	admin.MustExec("grant lake_role to lake_reader")
	admin.MustExec("set default role lake_role to lake_reader")
	admin.MustExec("grant select on sales.* to lake_reader")

	reader := testkit.NewTestKit(t, store)
	require.NoError(t, reader.Session().Auth(&auth.UserIdentity{Username: "lake_reader", Hostname: "%"}, nil, nil, nil))
	reader.MustGetErrCode("select * from lake_a.sales.orders", mysql.ErrTableaccessDenied)
	reader.MustQuery("show databases from lake_a").Check(testkit.Rows())
	admin.MustExec("grant select on lake_a.sales.orders to lake_role")
	reader.MustQuery("show databases in lake_a like 'sa%'").Check(testkit.Rows("sales"))
	reader.MustQuery("show full tables from lake_a.sales").Check(testkit.Rows("orders BASE TABLE"))
	reader.MustQuery("show tables from lake_b.sales").Check(testkit.Rows())
	reader.MustGetErrCode("select * from lake_b.sales.orders", mysql.ErrTableaccessDenied)
	reader.MustGetErrCode("select * from lake_c.sales.orders", mysql.ErrTableaccessDenied)
	require.NotEmpty(t, reader.MustQuery("desc lake_a.sales.orders").Rows())
	require.NotEmpty(t, reader.MustQuery("show snapshots from lake_a.sales.orders").Rows())
	require.NotEmpty(t, reader.MustQuery("show iceberg files from lake_a.sales.orders").Rows())
	require.NotEmpty(t, reader.MustQuery("show iceberg partitions from lake_a.sales.orders").Rows())
	reader.MustQuery(fmt.Sprintf("select count(*) from lake_a.sales.orders for version as of %d", before.CurrentSnapshot().SnapshotID)).
		Check(testkit.Rows("2"))
	admin.MustExec("grant select on lake_b.sales.orders to lake_reader")
	const join = "select a.title, b.id, n.id from lake_a.sales.orders a right join lake_b.sales.orders b " +
		"on a.id=b.id join sales.orders n on b.id=n.id order by b.id"
	reader.MustQuery(join).Check(testkit.Rows("red 1 1", "<nil> 2 2", "<nil> 3 3"))
	reader.MustExec("prepare qualified_stmt from 'select id from lake_a.sales.orders where id > ? order by id'")
	reader.MustExec("set @min_id=1")
	reader.MustQuery("execute qualified_stmt using @min_id").Check(testkit.Rows("2"))
	current.Store(after)
	reader.MustQuery("execute qualified_stmt using @min_id").Check(testkit.Rows("2", "3"))
	admin.MustExec("revoke select on lake_a.sales.orders from lake_role")
	reader.MustGetErrCode(join, mysql.ErrTableaccessDenied)
	reader.MustGetErrCode("execute qualified_stmt using @min_id", mysql.ErrTableaccessDenied)
	reader.MustQuery("select count(*) from lake_b.sales.orders").Check(testkit.Rows("3"))
	admin.MustExec("grant select on lake_a.sales.orders to lake_role")
	replacementWarehouse := warehouse + "/replacement"
	replacement, _ := makeIcebergScanFixture(t, replacementWarehouse)
	current.Store(replacement)
	reader.MustGetErrCode("select * from lake_a.sales.orders", mysql.ErrTableaccessDenied)
}

func writeIcebergTable(w http.ResponseWriter, tbl *table.Table) {
	_ = json.NewEncoder(w).Encode(map[string]any{
		"metadata-location": tbl.MetadataLocation(),
		"metadata":          tbl.Metadata(),
	})
}
