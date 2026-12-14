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

package icebergcatalog

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/stretchr/testify/require"
)

func TestCatalogReadOnlyOrigin(t *testing.T) {
	t.Setenv("TIDB_ICEBERG_CATALOG_TOKEN", "")
	var calls atomic.Int32
	var configPath atomic.Value
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		http.Error(w, "unexpected request", http.StatusBadRequest)
	}))
	defer receiver.Close()

	catalog := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/catalog/v1/config" {
			calls.Add(1)
			http.NotFound(w, r)
			return
		}
		switch configPath.Load() {
		case "redirect":
			http.Redirect(w, r, receiver.URL, http.StatusFound)
		case "different origin":
			fmt.Fprintf(w, `{"overrides":{"uri":%q}}`, receiver.URL)
		case "different path":
			fmt.Fprintf(w, `{"overrides":{"uri":%q}}`, "http://"+r.Host+"/other")
		}
	}))
	defer catalog.Close()
	cfg := config.IcebergCatalog{Schema: "lake", URI: catalog.URL + "/catalog", Namespace: []string{"analytics"}}
	require.NoError(t, cfg.Valid())

	configPath.Store("redirect")
	_, _, _, err := Open(context.Background(), cfg)
	require.ErrorContains(t, err, "Iceberg REST Catalog connect failed")

	for _, path := range []string{"different origin", "different path"} {
		configPath.Store(path)
		ctx, remote, closeCatalog, err := Open(context.Background(), cfg)
		require.NoError(t, err)
		_, err = remote.Names(ctx)
		closeCatalog()
		require.ErrorContains(t, err, "Iceberg REST Catalog list tables failed")
	}
	require.Zero(t, calls.Load())

	t.Setenv("TIDB_ICEBERG_CATALOG_TOKEN", "fixture-token")
	_, _, _, err = Open(context.Background(), cfg)
	require.ErrorContains(t, err, "bearer authentication requires HTTPS")
}
