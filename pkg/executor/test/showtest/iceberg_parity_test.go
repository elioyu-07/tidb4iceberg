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
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/auth"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/stretchr/testify/require"
)

// Exercise the same Spark-written snapshots through the opt-in file-boundary
// dispatcher, including its safe fallbacks for deletes and split files.
func TestIcebergAdaptiveReaderSparkParity(t *testing.T) {
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(cfg *config.Config) {
		cfg.Iceberg.AdaptivePrefetch = true
		cfg.Iceberg.ReadConcurrency = 4
	})
	TestIcebergSparkParity(t)
}

func TestIcebergSparkParity(t *testing.T) {
	dir := os.Getenv("TILAKE_ICEBERG_FIXTURE_DIR")
	if dir == "" {
		t.Skip("generate the Spark Iceberg fixtures in tests/iceberg")
	}
	dir, err := filepath.Abs(dir)
	require.NoError(t, err)
	data, err := os.ReadFile(filepath.Join(dir, "cases.json"))
	require.NoError(t, err)
	var cases []struct {
		Name              string
		Table             string
		Columns           []string
		Snapshot          int64
		MetadataLocation  string `json:"metadata_location"`
		Predicate         []string
		Where             string
		PlannedFiles      *int   `json:"planned_files"`
		CompareRowGroupIO bool   `json:"compare_row_group_io"`
		MetadataCount     *bool  `json:"metadata_count"`
		SplitCount        bool   `json:"split_count"`
		TimeZone          string `json:"time_zone"`
		Rows              [][]*string
		LiveFiles         []sparkIcebergFile `json:"live_files"`
		Tag               string
	}
	require.NoError(t, json.Unmarshal(data, &cases))
	require.NotEmpty(t, cases)

	type loadResponse struct {
		Location string          `json:"metadata-location"`
		Metadata json.RawMessage `json:"metadata"`
	}
	tables := make(map[string]loadResponse, len(cases))
	history := make(map[string]string)
	for _, tc := range cases {
		location, err := url.Parse(tc.MetadataLocation)
		require.NoError(t, err)
		metadata, err := os.ReadFile(location.Path)
		require.NoError(t, err)
		var snapshot struct {
			ID int64 `json:"current-snapshot-id"`
		}
		require.NoError(t, json.Unmarshal(metadata, &snapshot))
		require.NotZero(t, tc.Snapshot)
		require.Equal(t, tc.Snapshot, snapshot.ID, tc.Name)
		require.NotContains(t, tables, tc.Name)
		tables[tc.Name] = loadResponse{Location: tc.MetadataLocation, Metadata: metadata}
		history[tc.Table] = "history_" + tc.Table
		tables[history[tc.Table]] = tables[tc.Name]
	}

	var timestampHistory struct {
		MetadataLocation string `json:"metadata_location"`
		ExpiredLocation  string `json:"expired_location"`
		TieLocation      string `json:"tie_location"`
		Cases            []struct {
			Name     string
			Millis   int64
			Column   string
			Snapshot int64
			Rows     []string
		}
	}
	data, err = os.ReadFile(filepath.Join(dir, "timestamp-history.json"))
	if err == nil {
		require.NoError(t, json.Unmarshal(data, &timestampHistory))
		for name, location := range map[string]string{
			"time_history": timestampHistory.MetadataLocation,
			"time_expired": timestampHistory.ExpiredLocation,
			"time_tie":     timestampHistory.TieLocation,
		} {
			path, err := url.Parse(location)
			require.NoError(t, err)
			metadata, err := os.ReadFile(path.Path)
			require.NoError(t, err)
			tables[name] = loadResponse{Location: location, Metadata: metadata}
		}
	} else {
		require.ErrorIs(t, err, os.ErrNotExist)
	}

	const tablePath = "/v1/namespaces/checks/tables/"
	var evolving atomic.Pointer[loadResponse]
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/v1/config" {
			fmt.Fprint(w, `{"defaults":{},"overrides":{}}`)
			return
		}
		if r.URL.Path == strings.TrimSuffix(tablePath, "/") {
			names := make([]string, 0, len(tables)+1)
			for name := range tables {
				names = append(names, name)
			}
			if evolving.Load() != nil {
				names = append(names, "evolving")
			}
			sort.Strings(names)
			identifiers := make([]map[string]any, 0, len(names))
			for _, name := range names {
				identifiers = append(identifiers, map[string]any{"namespace": []string{"checks"}, "name": name})
			}
			if err := json.NewEncoder(w).Encode(map[string]any{"identifiers": identifiers}); err != nil {
				t.Errorf("encode Iceberg table list: %v", err)
			}
			return
		}
		name, found := strings.CutPrefix(r.URL.Path, tablePath)
		if !found {
			http.NotFound(w, r)
			return
		}
		table, ok := tables[name]
		if version := evolving.Load(); name == "evolving" && version != nil {
			table, ok = *version, true
		}
		if !ok {
			http.NotFound(w, r)
			return
		}
		if err := json.NewEncoder(w).Encode(table); err != nil {
			t.Errorf("encode Iceberg metadata: %v", err)
		}
	}))
	defer server.Close()

	warehouse := (&url.URL{Scheme: "file", Path: filepath.Join(dir, "warehouse")}).String()
	store := createStoreWithIcebergCatalogs(t,
		model.IcebergCatalogInfo{Name: pmodel.NewCIStr("spark_lake"), URI: server.URL, DataRoot: warehouse},
	)
	const qualifier = "spark_lake.checks."
	for _, tc := range cases {
		t.Run(tc.Name, func(t *testing.T) {
			t.Logf("compare Iceberg snapshot %d", tc.Snapshot)
			tk := testkit.NewTestKit(t, store)
			require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "localhost"}, nil, nil, nil))
			tk.MustExec(fmt.Sprintf("set time_zone = '%s'", tc.TimeZone))
			alias := qualifier + tc.Name
			var predicate string
			if tc.Where != "" {
				predicate = " where " + tc.Where
			}
			if len(tc.Predicate) != 0 {
				require.Len(t, tc.Predicate, 2)
				predicate = fmt.Sprintf(" where %s = '%s'", tc.Predicate[0], tc.Predicate[1])
			}
			expected := make([][]any, len(tc.Rows))
			for i, row := range tc.Rows {
				expected[i] = make([]any, len(row))
				for j, value := range row {
					if value == nil {
						expected[i][j] = "<nil>"
					} else {
						expected[i][j] = *value
					}
				}
			}
			projection := strings.Join(tc.Columns, ", ")
			if tc.Name == "nested_json_reference" {
				projection = `id, JSON_UNQUOTE(JSON_EXTRACT(detail, '$.city')), JSON_UNQUOTE(JSON_EXTRACT(detail, '$.amount')),
					JSON_UNQUOTE(JSON_EXTRACT(items, '$[0].qty')), COALESCE(JSON_LENGTH(items), -1),
					JSON_UNQUOTE(JSON_EXTRACT(attrs, '$[0].value[0]'))`
			}
			query := fmt.Sprintf("select %s from %s%s", projection, alias, predicate)
			require.ElementsMatch(t, expected, tk.MustQuery(query).Rows())
			if tc.Name == "typed_static_text_ci" {
				require.NotContains(t, tk.MustQuery("explain "+query).String(), "file filter:")
			}
			// Resolve every retained version through the same name and latest metadata.
			query = fmt.Sprintf("select %s from %s for version as of %d%s", projection, qualifier+history[tc.Table], tc.Snapshot, predicate)
			require.ElementsMatch(t, expected, tk.MustQuery(query).Rows())
			if tc.Tag != "" {
				historyTable := qualifier + history[tc.Table]
				tagged := fmt.Sprintf("%s for version as of '%s'", historyTable, tc.Tag)
				tagQuery := "select " + projection + " from " + tagged
				require.ElementsMatch(t, expected, tk.MustQuery(tagQuery).Rows())
				require.Contains(t, tk.MustQuery("explain "+tagQuery).String(), fmt.Sprintf("snapshot:%d", tc.Snapshot))
				for _, show := range []string{"show iceberg files from ", "show iceberg partitions from "} {
					byID := fmt.Sprintf("%s for version as of %d", historyTable, tc.Snapshot)
					require.NotEmpty(t, tk.MustQuery(show+tagged).Rows())
					require.ElementsMatch(t, tk.MustQuery(show+byID).Rows(), tk.MustQuery(show+tagged).Rows())
				}
				tk.MustContainErrMsg("select id from "+historyTable+" for version as of 'missing_tag'", `Iceberg tag "missing_tag" does not exist`)
				tk.MustContainErrMsg("select id from "+historyTable+" for version as of 'NOV_CLOSE'", `Iceberg tag "NOV_CLOSE" does not exist`)
				tk.MustContainErrMsg("select id from "+historyTable+" for version as of 'main'", `Iceberg reference "main" is not a tag`)
				tk.MustContainErrMsg("select id from "+historyTable+" for version as of '9223372036854775808'", "positive 64-bit snapshot ID")
				tk.MustExec("create user 'tag_reader'@'%'")
				reader := testkit.NewTestKit(t, store)
				require.NoError(t, reader.Session().Auth(&auth.UserIdentity{Username: "tag_reader", Hostname: "localhost"}, nil, nil, nil))
				reader.MustGetErrCode(tagQuery, mysql.ErrTableaccessDenied)
				reader.MustGetErrCode("show iceberg files from "+tagged, mysql.ErrTableaccessDenied)
				tk.MustExec("grant select on " + historyTable + " to 'tag_reader'@'%'")
				require.ElementsMatch(t, expected, reader.MustQuery(tagQuery).Rows())
				tk.MustExec("drop user 'tag_reader'@'%'")
			}
			if len(tc.LiveFiles) > 0 {
				checkIcebergMetadataParity(t, tk, alias, qualifier+history[tc.Table], tc.Snapshot, tc.LiveFiles)
			}
			if tc.Name == "v2_position_delete" {
				// A manifest inventory must also work if its listed data and delete
				// objects cannot be opened. Restore the Spark fixture for other cases.
				func() {
					for _, f := range tc.LiveFiles {
						u, err := url.Parse(f.Path)
						require.NoError(t, err)
						require.Equal(t, "file", u.Scheme)
						missing := u.Path + ".metadata-only-test"
						require.NoError(t, os.Rename(u.Path, missing))
						defer func() { require.NoError(t, os.Rename(missing, u.Path)) }()
					}
					checkIcebergMetadataParity(t, tk, alias, qualifier+history[tc.Table], tc.Snapshot, tc.LiveFiles)
				}()
			}
			if tc.MetadataCount != nil {
				plan := tk.MustQuery("explain analyze " + query).String()
				require.Contains(t, plan, fmt.Sprintf("snapshot:%d", tc.Snapshot))
				if *tc.MetadataCount {
					require.Contains(t, plan, "metadata_count: true")
					require.Contains(t, plan, "data_files_opened: 0")
				} else {
					require.NotContains(t, plan, "metadata_count: true")
				}
				if tc.SplitCount {
					require.Regexp(t, `files: (?:[2-9]|[1-9][0-9]+),`, plan)
					require.Contains(t, plan, "planned_unique_data_files: 1,")
					// Force manifest estimation with the retained date predicate.
					splitPlan := tk.MustQuery("explain select sum(length(payload)) from " + alias + " where order_date >= DATE '2026-12-08'").String()
					require.Contains(t, splitPlan, "est_data_rows:16000,")
					require.Contains(t, splitPlan, "est_files:1,")
					require.Regexp(t, `est_scan_tasks:(?:[2-9]|[1-9][0-9]+),`, splitPlan)
				}
			}

			if strings.HasPrefix(tc.Name, "m2_static_") {
				tk.MustExec("set tidb_iceberg_integer_pushdown=off")
				require.ElementsMatch(t, expected, tk.MustQuery(query).Rows())
				off := tk.MustQuery("explain analyze " + query).String()
				require.Contains(t, off, "data_files_opened: 3,")
				tk.MustExec("set tidb_iceberg_integer_pushdown=on")
				on := tk.MustQuery("explain analyze " + query).String()
				require.Contains(t, on, "data_files_opened: 2,")
				require.Contains(t, on, "file filter:")
			}
			if tc.PlannedFiles != nil {
				plan := tk.MustQuery("explain analyze " + query).String()
				require.Contains(t, plan, fmt.Sprintf("snapshot:%d", tc.Snapshot))
				require.Contains(t, plan, fmt.Sprintf("files: %d,", *tc.PlannedFiles))
				require.Contains(t, plan, "plan_time:")
				require.Contains(t, plan, "planned_data_bytes:")
				if tc.CompareRowGroupIO {
					full := tk.MustQuery(fmt.Sprintf("explain analyze select %s from %s", projection, alias)).String()
					require.Contains(t, full, "files: 1,")
					require.Contains(t, full, "footer_profiled_files: 1,")
					require.Contains(t, plan, "footer_profiled_files: 1,")
					touched := regexp.MustCompile(`row_groups_touched: (\d+)`)
					groups := func(text string) int {
						parts := touched.FindStringSubmatch(text)
						require.Len(t, parts, 2)
						n, err := strconv.Atoi(parts[1])
						require.NoError(t, err)
						return n
					}
					require.Positive(t, groups(plan))
					require.Greater(t, groups(full), groups(plan))
					readBytes := regexp.MustCompile(`read_bytes: ([0-9]+)`)
					prunedRead := readBytes.FindStringSubmatch(plan)
					fullRead := readBytes.FindStringSubmatch(full)
					require.Len(t, prunedRead, 2)
					require.Len(t, fullRead, 2)
					prunedBytes, err := strconv.ParseInt(prunedRead[1], 10, 64)
					require.NoError(t, err)
					fullBytes, err := strconv.ParseInt(fullRead[1], 10, 64)
					require.NoError(t, err)
					require.Less(t, prunedBytes, fullBytes/2, "row-group pruning: %s vs %s", plan, full)
					t.Logf("one data file in both plans, bytes read %d → %d", fullBytes, prunedBytes)
				}
			}
		})
	}

	t.Run("timestamp_history", func(t *testing.T) {
		if _, ok := tables["time_history"]; !ok {
			t.Skip("regenerate Spark fixtures for timestamp history")
		}
		tk := testkit.NewTestKit(t, store)
		require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "localhost"}, nil, nil, nil))
		tk.MustExec("set time_zone = '+00:00'")
		const historyTable = qualifier + "time_history"
		atClause := func(instant time.Time, layout string) string {
			return " FOR TIMESTAMP AS OF '" + instant.Format(layout) + "'"
		}
		query := func(column, table string, instant time.Time, layout string) string {
			return "SELECT id, " + column + " FROM " + table + atClause(instant, layout) + " ORDER BY id"
		}
		for _, tc := range timestampHistory.Cases {
			t.Run(tc.Name, func(t *testing.T) {
				tk := testkit.NewTestKit(t, store)
				require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "localhost"}, nil, nil, nil))
				tk.MustExec("set time_zone = '+00:00'")
				instant := time.UnixMilli(tc.Millis).UTC()
				tk.MustQuery(query(tc.Column, historyTable, instant, "2006-01-02 15:04:05.000")).Check(testkit.Rows(tc.Rows...))
				tableAtTime := historyTable + atClause(instant, time.RFC3339Nano)
				require.Contains(t, tk.MustQuery("EXPLAIN SELECT id FROM "+tableAtTime).String(),
					fmt.Sprintf("snapshot:%d", tc.Snapshot))
				for _, show := range []string{"SHOW ICEBERG FILES FROM ", "SHOW ICEBERG PARTITIONS FROM "} {
					byID := fmt.Sprintf("%s FOR VERSION AS OF %d", historyTable, tc.Snapshot)
					require.ElementsMatch(t, tk.MustQuery(show+byID).Rows(), tk.MustQuery(show+tableAtTime).Rows())
				}
			})
		}
		require.Len(t, timestampHistory.Cases, 5)
		first := time.UnixMilli(timestampHistory.Cases[0].Millis).UTC()
		second := time.UnixMilli(timestampHistory.Cases[2].Millis).UTC()
		rollback := time.UnixMilli(timestampHistory.Cases[4].Millis).UTC()
		tk.MustQuery("SELECT a.label, b.status FROM " + historyTable + atClause(first, time.RFC3339Nano) +
			" a JOIN " + historyTable + atClause(second, time.RFC3339Nano) + " b ON a.id < b.id").Check(testkit.Rows("first second"))
		tk.MustQuery(query("label", qualifier+"time_tie", second, time.RFC3339Nano)).Check(testkit.Rows("1 first"))
		tk.MustContainErrMsg(query("label", qualifier+"time_expired", second, time.RFC3339Nano), "no retained Iceberg snapshot")
		tk.MustQuery(query("label", qualifier+"time_expired", rollback, time.RFC3339Nano)).Check(testkit.Rows("1 first"))
		tk.MustContainErrMsg(query("label", historyTable, first.Add(-time.Microsecond), time.RFC3339Nano), "no retained Iceberg snapshot")
		tk.MustContainErrMsg("SELECT id FROM "+historyTable+" FOR TIMESTAMP AS OF '2026-02-30 12:00:00'", "invalid Iceberg timestamp")

		tk.MustExec("SET time_zone = '+08:00'")
		local := second.In(time.FixedZone("UTC+08:00", 8*60*60))
		tk.MustQuery(query("status", historyTable, local, "2006-01-02 15:04:05.000")).Check(testkit.Rows("1 first", "2 second"))
		tk.MustQuery(query("status", historyTable, second, time.RFC3339Nano)).Check(testkit.Rows("1 first", "2 second"))
		tk.MustExec("SET time_zone = 'America/New_York'")
		tk.MustContainErrMsg("SELECT id FROM "+historyTable+" FOR TIMESTAMP AS OF '2026-03-08 02:30:00'", "invalid Iceberg timestamp")

		tk.MustExec("CREATE USER 'timestamp_reader'@'%'")
		reader := testkit.NewTestKit(t, store)
		require.NoError(t, reader.Session().Auth(&auth.UserIdentity{Username: "timestamp_reader", Hostname: "localhost"}, nil, nil, nil))
		reader.MustGetErrCode(query("status", historyTable, second, time.RFC3339Nano), mysql.ErrTableaccessDenied)
		reader.MustGetErrCode("SHOW ICEBERG FILES FROM "+historyTable+atClause(second, time.RFC3339Nano), mysql.ErrTableaccessDenied)
		tk.MustExec("GRANT SELECT ON " + historyTable + " TO 'timestamp_reader'@'%'")
		reader.MustQuery(query("status", historyTable, second, time.RFC3339Nano)).Check(testkit.Rows("1 first", "2 second"))
		tk.MustExec("DROP USER 'timestamp_reader'@'%'")
	})

	t.Run("nested_scalar_reads", func(t *testing.T) {
		if _, ok := tables["nested_current"]; !ok {
			t.Skip("regenerate Spark fixture for nested columns")
		}
		tk := testkit.NewTestKit(t, store)
		require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "localhost"}, nil, nil, nil))
		tk.MustExec("use test")
		const nestedOrders = qualifier + "history_nested_orders"
		for _, name := range []string{nestedOrders, qualifier + "nested_current"} {
			tk.MustQuery("select order_id from " + name + " order by order_id").Check(testkit.Rows("1001", "1002", "1003"))
			tk.MustQuery("select count(*) from " + name).Check(testkit.Rows("3"))
			tk.MustQuery("select 1 from " + name + " limit 2").Check(testkit.Rows("1", "1"))
			tk.MustQuery("select * from " + name + " where order_id=1001").Check(testkit.Rows(`{"city": "Shanghai"} 1001 101 [11, 12] [{"key": "channel", "value": "app"}]`))
			tk.MustQuery("select count(attrs) from " + name).Check(testkit.Rows("2"))
			require.Contains(t, tk.MustQuery("show columns from "+name).String(), "json")
		}
		tk.MustExec("create table buyers(id bigint primary key, label varchar(20))")
		tk.MustExec("insert into buyers values(101,'Alice'),(102,'Bob')")
		tk.MustQuery("select o.order_id,b.label from " + nestedOrders + " o join buyers b on o.customer_id=b.id order by o.order_id").
			Check(testkit.Rows("1001 Alice", "1002 Bob", "1003 Alice"))
		tk.MustExec("prepare nested_scalar from 'select order_id from " + nestedOrders + " where order_id >= ? order by order_id'")
		tk.MustExec("set @nested_min = 1002")
		tk.MustQuery("execute nested_scalar using @nested_min").Check(testkit.Rows("1002", "1003"))
	})

	t.Run("fixed_uuid_joins", func(t *testing.T) {
		if _, ok := tables["raw_types_v2_current"]; !ok {
			t.Skip("regenerate Spark fixture for fixed and uuid columns")
		}
		tk := testkit.NewTestKit(t, store)
		require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "localhost"}, nil, nil, nil))
		tk.MustExec("use test")
		tk.MustExec("create table raw_keys (uid varchar(36), b varbinary(4))")
		tk.MustExec("insert into raw_keys values ('550e8400-e29b-41d4-a716-446655440000',X'0000FF20')")
		tk.MustQuery("select a.id from spark_lake.checks.history_raw_types_v2 a join raw_keys b on a.uid=b.uid").Check(testkit.Rows("1"))
		tk.MustQuery("select a.id from spark_lake.checks.history_raw_types_v2 a join raw_keys b on a.b4=b.b").Check(testkit.Rows("1"))
		tk.MustQuery("select id from spark_lake.checks.history_raw_types_v2 where b4=x'0000FF'").Check(testkit.Rows())
		tk.MustQuery("select id from spark_lake.checks.history_raw_types_v2 where b4=x'0000FF20'").Check(testkit.Rows("1"))
	})

	t.Run("prepared_schema_evolution", func(t *testing.T) {
		before, ok := tables["v2_position_delete"]
		require.True(t, ok)
		after, ok := tables["v2_evolved_schema_and_partition"]
		require.True(t, ok)
		evolving.Store(&before)
		tk := testkit.NewTestKit(t, store)
		require.NoError(t, tk.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "localhost"}, nil, nil, nil))
		tk.MustExec("prepare old_column from 'select category from spark_lake.checks.evolving where id = 1'")
		tk.MustQuery("execute old_column").Check(testkit.Rows("red"))
		evolving.Store(&after)
		tk.MustGetErrCode("execute old_column", mysql.ErrBadField)
		tk.MustExec("deallocate prepare old_column")
		tk.MustExec("prepare new_column from 'select label from spark_lake.checks.evolving where id = 1'")
		tk.MustQuery("execute new_column").Check(testkit.Rows("red"))
		tk.MustExec("deallocate prepare new_column")
	})
}

// Spark's per-snapshot files table reports physical file counts, including
// positional and equality delete files (not deleted manifest entries).
type sparkIcebergFile struct {
	Content    int
	SpecID     int `json:"spec_id"`
	Path       string
	FileFormat string `json:"file_format"`
	Records    int64
	Size       int64
}

func checkIcebergMetadataParity(t *testing.T, tk *testkit.TestKit, current, history string, version int64, expected []sparkIcebergFile) {
	t.Helper()
	content := []string{"Data", "Positional_Deletes", "Equality_Deletes"}
	check := func(target string) {
		files := tk.MustQuery("show iceberg files from " + target).Rows()
		wantFiles := make([][]any, 0, len(expected))
		for _, f := range expected {
			wantFiles = append(wantFiles, []any{
				strconv.FormatInt(version, 10), strconv.Itoa(f.SpecID), content[f.Content], f.Path,
				f.FileFormat, strconv.FormatInt(f.Records, 10), strconv.FormatInt(f.Size, 10),
			})
		}
		type counts struct{ data, pos, eq, records, bytes int64 }
		type key struct{ spec, partition string }
		groups := make(map[key]counts)
		var actual [][]any
		for _, row := range files {
			actual = append(actual, append(append([]any{}, row[0:2]...), row[3:]...))
			k := key{row[1].(string), row[2].(string)}
			var partition map[string]any
			require.NoError(t, json.Unmarshal([]byte(k.partition), &partition))
			c := groups[k]
			switch row[3] {
			case content[0]:
				c.data++
				records, err := strconv.ParseInt(row[6].(string), 10, 64)
				require.NoError(t, err)
				size, err := strconv.ParseInt(row[7].(string), 10, 64)
				require.NoError(t, err)
				c.records += records
				c.bytes += size
			case content[1]:
				c.pos++
			case content[2]:
				c.eq++
			}
			groups[k] = c
		}
		require.ElementsMatch(t, wantFiles, actual)
		if strings.Contains(current, "day_and_month") {
			distinct := make(map[string]bool)
			for k := range groups {
				distinct[k.spec] = true
			}
			require.Greater(t, len(distinct), 1, "partition evolution keeps old and new specs distinct")
			var hasDay, hasMonth, hasNull bool
			for k := range groups {
				hasDay = hasDay || strings.Contains(k.partition, `:"2026-12-08"`)
				hasMonth = hasMonth || strings.Contains(k.partition, `:"2026-12"`)
				hasNull = hasNull || strings.Contains(k.partition, `:null`)
			}
			require.True(t, hasDay && hasMonth && hasNull, "human-readable transformed dates and NULL partitions: %v", groups)
		}
		if strings.Contains(current, "v2_position_delete") {
			require.Contains(t, groups, key{"0", `{"category":"red"}`})
			require.Positive(t, groups[key{"0", `{"category":"red"}`}].pos)
		}
		wantPartitions := make([][]any, 0, len(groups))
		for k, c := range groups {
			wantPartitions = append(wantPartitions, []any{strconv.FormatInt(version, 10), k.spec, k.partition,
				strconv.FormatInt(c.data, 10), strconv.FormatInt(c.pos, 10), strconv.FormatInt(c.eq, 10),
				strconv.FormatInt(c.records, 10), strconv.FormatInt(c.bytes, 10)})
		}
		require.ElementsMatch(t, wantPartitions, tk.MustQuery("show iceberg partitions from "+target).Rows())
	}
	check(current)
	check(fmt.Sprintf("%s for version as of %d", history, version))
}
