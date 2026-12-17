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
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/externaltable/scanapi"
	"github.com/pingcap/tidb/pkg/internal/externaltabletest"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/auth"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/stretchr/testify/require"
)

func externalTestContext(t *testing.T, catalog *externaltabletest.Catalog) context.Context {
	return scanapi.WithReadCatalog(kv.WithInternalSourceType(t.Context(), kv.InternalTxnOthers), "memory_lake", catalog)
}

func TestExternalScanWithoutIceberg(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	const scan = " from memory_lake.test.orders"
	catalog := &externaltabletest.Catalog{}
	ctx := externalTestContext(t, catalog)

	tk.MustQueryWithContext(ctx, "select label"+scan+" where id between 1 and 3 and label is not null").Check(testkit.Rows("two"))
	tk.MustExec("create table test.orders (id bigint primary key)")
	tk.MustExec("insert into test.orders values (2),(3)")
	tk.MustQueryWithContext(ctx, "select /*+ HASH_JOIN(n,m) */ m.label from test.orders n join memory_lake.test.orders m on n.id=m.id").Check(testkit.Rows("two"))
	tk.MustQueryWithContext(ctx, "select count(*)"+scan).Check(testkit.Rows("2"))
	plan := tk.MustQueryWithContext(ctx, "explain select count(*)"+scan).String()
	require.Contains(t, plan, "[memory]")
	require.NotContains(t, plan, "[iceberg]")
	require.NotContains(t, plan, "metadata count candidate")
	before := catalog.Bind.Load()
	tk.MustQueryWithContext(ctx, "select count(*) from memory_lake.test.orders a cross join memory_lake.TEST.ORDERS b").Check(testkit.Rows("4"))
	require.Equal(t, before+1, catalog.Bind.Load())

	for _, tc := range []struct {
		name    string
		catalog *externaltabletest.Catalog
	}{
		{"limit", &externaltabletest.Catalog{}},
		{"cancel", &externaltabletest.Catalog{Started: make(chan struct{})}},
		{"open-error", &externaltabletest.Catalog{FailOpen: true}},
		{"read-error", &externaltabletest.Catalog{FailRead: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tk := testkit.NewTestKit(t, store)
			ctx, cancel := context.WithCancel(externalTestContext(t, tc.catalog))
			defer cancel()
			if tc.name == "limit" {
				tk.MustQueryWithContext(ctx, "select id"+scan+" limit 1").Check(testkit.Rows("1"))
				require.EqualValues(t, 1, tc.catalog.Reads.Load())
			} else {
				rs, err := tk.ExecWithContext(ctx, "select id"+scan)
				if tc.name == "open-error" {
					require.ErrorContains(t, err, externaltabletest.ErrOpen.Error())
				} else {
					require.NoError(t, err)
					if tc.name == "cancel" {
						done := make(chan error, 1)
						go func() { done <- rs.Next(ctx, rs.NewChunk(nil)) }()
						select {
						case <-tc.catalog.Started:
							cancel()
						case <-time.After(5 * time.Second):
							cancel()
							t.Fatal("reader did not start")
						}
						select {
						case err := <-done:
							require.ErrorContains(t, err, context.Canceled.Error())
						case <-time.After(5 * time.Second):
							t.Fatal("reader did not honor cancellation")
						}
					} else {
						require.ErrorContains(t, rs.Next(ctx, rs.NewChunk(nil)), externaltabletest.ErrRead.Error())
					}
					require.NoError(t, rs.Close())
				}
			}
			require.EqualValues(t, 1, tc.catalog.Opens.Load())
			require.EqualValues(t, 1, tc.catalog.Closes.Load())
			require.Zero(t, tc.catalog.Active.Load())
		})
	}
}

func TestExternalZeroColumnBatch(t *testing.T) {
	catalog := &externaltabletest.Catalog{}
	binding, err := catalog.BindCurrent(t.Context(), scanapi.ReadName{
		Namespace: pmodel.NewCIStr("test"), Table: pmodel.NewCIStr("orders"),
	})
	require.NoError(t, err)
	reader := binding.Read.NewScanPlanner(t.Context(), false).BuildScan().NewReader(scanapi.ReadOptions{})
	require.NoError(t, reader.Open(t.Context()))
	t.Cleanup(func() { require.NoError(t, reader.Close()) })
	out := chunk.NewChunkWithCapacity(nil, 2)
	for _, rows := range []int{1, 1, 0} {
		require.NoError(t, reader.Next(t.Context(), out))
		require.Equal(t, rows, out.NumRows())
		require.Zero(t, out.NumCols())
	}
}

func TestExternalIncompleteEvidenceFallback(t *testing.T) {
	tk := testkit.NewTestKit(t, testkit.CreateMockStore(t))
	tk.MustExec("create table test.join_keys (id bigint primary key)")
	tk.MustExec("insert into test.join_keys values (2),(9)")
	ctx := externalTestContext(t, &externaltabletest.Catalog{IncompleteEvidence: true})
	const count = "select count(*) from memory_lake.test.orders where id = 1"
	tk.MustQueryWithContext(ctx, count).Check(testkit.Rows("1"))
	require.NotContains(t, tk.MustQueryWithContext(ctx, "explain "+count).String(), "metadata count candidate")
	const join = "select /*+ HASH_JOIN(k,m) HASH_JOIN_BUILD(k) */ m.id from test.join_keys k join memory_lake.test.orders m on k.id=m.id"
	for _, version := range []string{"legacy", "optimized"} {
		tk.MustExec("set @@tidb_hash_join_version = '" + version + "'")
		tk.MustQueryWithContext(ctx, join).Check(testkit.Rows("2"))
		require.NotContains(t, tk.MustQueryWithContext(ctx, "explain analyze "+join).String(), "candidate pruning")
	}
}

func TestExternalGrantScopeAndPreparedRevocation(t *testing.T) {
	store := testkit.CreateMockStore(t)
	admin := testkit.NewTestKit(t, store)
	require.NoError(t, admin.Session().Auth(&auth.UserIdentity{Username: "root", Hostname: "localhost"}, nil, nil, nil))
	admin.MustExec("create table test.orders (id bigint primary key)")
	admin.MustExec("create user memory_reader")
	admin.MustExec("grant select on test.* to memory_reader")
	reader := testkit.NewTestKit(t, store)
	require.NoError(t, reader.Session().Auth(&auth.UserIdentity{Username: "memory_reader", Hostname: "%"}, nil, nil, nil))

	catalog := &externaltabletest.Catalog{Source: "one"}
	ctx := externalTestContext(t, catalog)
	ctx = scanapi.WithReadCatalog(ctx, "other_memory", &externaltabletest.Catalog{Source: "two"})
	const query = "select count(*) from memory_lake.test.orders"
	checkDenied := func(sql string) {
		rs, err := reader.ExecWithContext(ctx, sql)
		if rs != nil {
			require.NoError(t, rs.Close())
		}
		require.Error(t, err)
		sqlError, ok := errors.Cause(err).(*terror.Error)
		require.Truef(t, ok, "%v", err)
		require.Equal(t, uint16(mysql.ErrTableaccessDenied), terror.ToSQLError(sqlError).Code)
	}
	reader.MustQuery("select count(*) from test.orders").Check(testkit.Rows("0"))
	checkDenied(query)
	grant, err := catalog.BindCurrent(ctx, scanapi.ReadName{Namespace: pmodel.NewCIStr("test"), Table: pmodel.NewCIStr("orders")})
	require.NoError(t, err)
	// The test-only source does not expose SQL DDL. Seed the same persisted
	// grant record that the Iceberg GRANT/REVOKE SQL tests exercise.
	admin.MustExec("insert into mysql.tables_priv (Host,DB,User,Table_name,Table_priv) values ('%',?,'memory_reader',?,'Select')",
		grant.PrivilegeDB, grant.PrivilegeKey)
	admin.MustExec("flush privileges")
	reader.MustQueryWithContext(ctx, query).Check(testkit.Rows("2"))
	checkDenied("select count(*) from other_memory.test.orders")
	_, err = reader.ExecWithContext(ctx, "prepare memory_stmt from '"+query+"'")
	require.NoError(t, err)
	reader.MustQueryWithContext(ctx, "execute memory_stmt").Check(testkit.Rows("2"))
	admin.MustExec("delete from mysql.tables_priv where DB=? and User='memory_reader' and Table_name=?", grant.PrivilegeDB, grant.PrivilegeKey)
	admin.MustExec("flush privileges")
	checkDenied("execute memory_stmt")
	reader.MustQuery("select count(*) from test.orders").Check(testkit.Rows("0"))
}
