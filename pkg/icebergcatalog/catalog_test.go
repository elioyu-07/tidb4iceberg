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
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/parser/model"
	"github.com/stretchr/testify/require"
)

func TestCatalogReadOnlyOrigin(t *testing.T) {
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
	cfg := config.IcebergCatalog{CatalogName: "lake", URI: catalog.URL + "/catalog", Namespace: []string{"analytics"}}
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

	_, _, _, err = openRESTCatalog(context.Background(), cfg, catalogTransport{token: "fixture-token"})
	require.ErrorContains(t, err, "bearer authentication requires HTTPS")
}

func TestIcebergCatalogCredentialRotation(t *testing.T) {
	const original = "first-fixture-token"
	const rotated = "second-fixture-token"
	var expected atomic.Value
	expected.Store(original)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if len(r.Header.Values("X-Iceberg-Access-Delegation")) != 0 {
			http.Error(w, "storage credential delegation is not enabled", http.StatusForbidden)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+expected.Load().(string) {
			w.WriteHeader(http.StatusUnauthorized)
			fmt.Fprint(w, `{"error":{"code":401,"type":"NotAuthorizedException","message":"fixture-private-message"}}`)
			return
		}
		switch r.URL.Path {
		case "/v1/config":
			fmt.Fprint(w, `{"defaults":{},"overrides":{}}`)
		case "/v1/namespaces/analytics/tables":
			fmt.Fprint(w, `{"identifiers":[{"namespace":["analytics"],"name":"orders"}]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	// Trust the local TLS fixture for the duration of this test.
	originalTransport := http.DefaultTransport
	transport := server.Client().Transport.(*http.Transport).Clone()
	http.DefaultTransport = transport
	defer func() {
		http.DefaultTransport = originalTransport
		transport.CloseIdleConnections()
	}()
	defer config.RestoreFunc()()
	tokenPath := filepath.Join(t.TempDir(), "catalog-token")
	config.UpdateGlobal(func(c *config.Config) {
		c.Iceberg.AuthProfiles = map[string]config.IcebergCatalogAuthProfile{
			"lake": {URI: server.URL, TokenFile: tokenPath},
		}
	})
	cfg := config.IcebergCatalog{CatalogName: "lake", URI: server.URL, Namespace: []string{"analytics"}, AuthProfile: "lake"}
	require.NoError(t, os.WriteFile(tokenPath, []byte(original), 0600))
	verify := func() {
		ctx, remote, closeCatalog, err := Open(context.Background(), cfg)
		require.NoError(t, err)
		defer closeCatalog()
		names, err := remote.Names(ctx)
		require.NoError(t, err)
		require.Equal(t, []model.CIStr{model.NewCIStr("orders")}, names)
	}
	verify()

	expected.Store(rotated)
	_, _, _, err := Open(context.Background(), cfg)
	require.ErrorContains(t, err, "Iceberg REST Catalog connect failed")
	require.NotContains(t, err.Error(), "fixture-private-message")
	require.NotContains(t, err.Error(), original)
	require.NoError(t, os.WriteFile(tokenPath, []byte(rotated), 0600))
	verify()
}

func TestIcebergCatalogDeadline(t *testing.T) {
	canceled := make(chan struct{})
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/config":
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"defaults":{},"overrides":{}}`)
		case "/v1/namespaces/analytics/tables/orders":
			select {
			case <-r.Context().Done():
				close(canceled)
			case <-release:
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	defer close(release)
	cfg := config.IcebergCatalog{CatalogName: "lake", URI: server.URL, Namespace: []string{"analytics"}}
	ctx, remote, closeCatalog, err := Open(context.Background(), cfg)
	require.NoError(t, err)
	defer closeCatalog()
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	_, err = remote.Load(ctx, model.NewCIStr("orders"))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	select {
	case <-canceled:
	case <-time.After(2 * time.Second):
		t.Fatal("the Catalog request stayed open after its deadline")
	}
}

func TestIcebergDataRoot(t *testing.T) {
	base := t.TempDir()
	root := filepath.Join(base, "table")
	require.NoError(t, os.Mkdir(root, 0700))
	inside := filepath.Join(root, "inside")
	outside := filepath.Join(base, "outside")
	require.NoError(t, os.WriteFile(inside, []byte("parquet"), 0600))
	require.NoError(t, os.WriteFile(outside, []byte("outside"), 0600))
	require.NoError(t, os.Symlink(outside, filepath.Join(root, "escape")))

	cfg := config.IcebergCatalog{DataRoot: (&url.URL{Scheme: "file", Path: root}).String()}
	fsys, owner, err := openDataRoot(context.Background(), cfg)
	require.NoError(t, err)
	defer owner.Close()

	f, err := fsys.Open((&url.URL{Scheme: "file", Path: inside}).String())
	require.NoError(t, err)
	got, err := io.ReadAll(f)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	require.Equal(t, "parquet", string(got))

	for _, location := range []string{
		outside, root + "/../outside", root + "_other/file", root + "/escape", "s3://bucket/file",
	} {
		f, err := fsys.Open(location)
		if f != nil {
			_ = f.Close()
		}
		require.Error(t, err, location)
	}
	require.Error(t, fsys.Remove(inside))
}

func TestIcebergS3DataRoot(t *testing.T) {
	var requests atomic.Int64
	var accessKey atomic.Value
	accessKey.Store("fixture-key")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.URL.Path != "/bucket/warehouse/data.parquet" {
			http.NotFound(w, r)
			return
		}
		credential := "Credential=" + accessKey.Load().(string) + "/"
		if !strings.Contains(r.Header.Get("Authorization"), credential) {
			http.Error(w, "fixture credential expired", http.StatusForbidden)
			return
		}
		http.ServeContent(w, r, "data.parquet", time.Time{}, bytes.NewReader([]byte("parquet-range")))
	}))
	defer server.Close()
	t.Setenv("AWS_ENDPOINT_URL_S3", server.URL)
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_ACCESS_KEY_ID", "fixture-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "fixture-secret")
	t.Setenv("AWS_SESSION_TOKEN", "")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")

	cfg := config.IcebergCatalog{DataRoot: "s3://bucket/warehouse"}
	fsys, owner, err := openDataRoot(context.Background(), cfg)
	require.NoError(t, err)
	defer owner.Close()
	f, err := fsys.Open("s3://bucket/warehouse/data.parquet")
	require.NoError(t, err)
	buf := make([]byte, 5)
	_, err = f.ReadAt(buf, 8)
	require.NoError(t, err)
	require.Equal(t, "range", string(buf))
	require.NoError(t, f.Close())
	before := requests.Load()
	require.Greater(t, before, int64(0))

	for _, location := range []string{"s3://other/warehouse/data.parquet", "s3://bucket/warehouse-other/data.parquet"} {
		_, err := fsys.Open(location)
		require.ErrorIs(t, err, errIcebergPath)
	}
	require.Equal(t, before, requests.Load())

	accessKey.Store("rotated-fixture-key")
	t.Setenv("AWS_ACCESS_KEY_ID", "rotated-fixture-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "rotated-fixture-secret")
	fsys, rotatedOwner, err := openDataRoot(context.Background(), cfg)
	require.NoError(t, err)
	defer rotatedOwner.Close()
	f, err = fsys.Open("s3://bucket/warehouse/data.parquet")
	require.NoError(t, err)
	_, err = f.ReadAt(buf, 0)
	require.NoError(t, err)
	require.NoError(t, f.Close())
	require.Equal(t, "parqu", string(buf))
}
