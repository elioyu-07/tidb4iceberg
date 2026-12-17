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
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/thrift/lib/go/thrift"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/beltran/gohive/hive_metastore"
	"github.com/jcmturner/gokrb5/v8/gssapi"
	"github.com/jcmturner/gokrb5/v8/iana/keyusage"
	"github.com/jcmturner/gokrb5/v8/messages"
	"github.com/jcmturner/gokrb5/v8/types"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/stretchr/testify/require"
)

func TestIcebergOAuth2Refresh(t *testing.T) {
	defer config.RestoreFunc()()
	var count atomic.Int32
	var expected atomic.Value
	var gotSecret atomic.Value
	expected.Store("private-1")
	gotSecret.Store("")
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/tokens":
			id, secret, _ := r.BasicAuth()
			if id != "iceberg-client" || secret == "" || r.FormValue("scope") != "catalog.read" {
				http.Error(w, "bad OAuth request with private context", http.StatusBadRequest)
				return
			}
			gotSecret.Store(secret)
			n := count.Add(1)
			expected.Store(fmt.Sprintf("private-%d", n))
			fmt.Fprintf(w, `{"access_token":"private-%d","token_type":"Bearer","expires_in":3600}`, n)
		case "/catalog/v1/config":
			if r.Header.Get("Authorization") != "Bearer "+expected.Load().(string) {
				w.WriteHeader(http.StatusUnauthorized)
				fmt.Fprint(w, `{"error":{"code":401,"type":"NotAuthorizedException","message":"secret-remote-message"}}`)
				return
			}
			fmt.Fprint(w, `{"defaults":{},"overrides":{}}`)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	originalTransport := http.DefaultTransport
	http.DefaultTransport = server.Client().Transport
	defer func() { http.DefaultTransport = originalTransport }()
	file := filepath.Join(t.TempDir(), "secret")
	require.NoError(t, os.WriteFile(file, []byte("first-secret"), 0600))
	profile := config.IcebergCatalogAuthProfile{
		URI: server.URL + "/catalog", OAuth2TokenURL: server.URL + "/tokens",
		OAuth2ClientID: "iceberg-client", OAuth2ClientSecretFile: file, OAuth2Scope: "catalog.read",
	}
	config.UpdateGlobal(func(c *config.Config) {
		c.Iceberg.AuthProfiles = map[string]config.IcebergCatalogAuthProfile{"oauth": profile}
	})
	cfg := config.IcebergCatalog{CatalogName: "lake", URI: profile.URI, AuthProfile: "oauth"}
	open := func() error {
		_, _, close, err := Open(context.Background(), cfg)
		if close != nil {
			close()
		}
		return err
	}
	var wg sync.WaitGroup
	errs := make(chan error, 12)
	for range cap(errs) {
		wg.Go(func() { errs <- open() })
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.EqualValues(t, 1, count.Load(), "concurrent opens should use one token exchange")

	s := oauthSource(profile)
	s.mu.Lock()
	s.until = time.Now().Add(-time.Second)
	s.mu.Unlock()
	require.NoError(t, open())
	require.EqualValues(t, 2, count.Load(), "expired token was not refreshed")

	expected.Store("invalidated-by-provider")
	require.NoError(t, open())
	require.EqualValues(t, 3, count.Load(), "a provider 401 should force exactly one token exchange")
	fileNext := file + ".tmp"
	require.NoError(t, os.WriteFile(fileNext, []byte("second-secret"), 0600))
	require.NoError(t, os.Rename(fileNext, file))
	require.NoError(t, open())
	require.EqualValues(t, 4, count.Load())
	require.Equal(t, "second-secret", gotSecret.Load())

	cfg.URI += "/wrong"
	require.ErrorContains(t, open(), "does not match its auth profile")
	require.EqualValues(t, 4, count.Load(), "credentials must not be used at a different catalog URI")
}

func TestIcebergOAuth2RejectsRedirect(t *testing.T) {
	var redirected atomic.Int32
	sink := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		redirected.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer sink.Close()
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, sink.URL, http.StatusTemporaryRedirect)
	}))
	defer server.Close()
	originalTransport := http.DefaultTransport
	http.DefaultTransport = server.Client().Transport
	defer func() { http.DefaultTransport = originalTransport }()
	file := filepath.Join(t.TempDir(), "secret")
	require.NoError(t, os.WriteFile(file, []byte("first-secret"), 0600))
	profile := config.IcebergCatalogAuthProfile{OAuth2TokenURL: server.URL, OAuth2ClientID: "id", OAuth2ClientSecretFile: file}
	_, err := oauthSource(profile).accessToken(context.Background())
	require.ErrorContains(t, err, "Iceberg OAuth2 token request failed")
	require.NotContains(t, err.Error(), "first-secret")
	require.Zero(t, redirected.Load())
}

func TestIcebergS3RoleIsolation(t *testing.T) {
	defer config.RestoreFunc()()
	var requestsA, requestsB, s3Requests atomic.Int32
	stsServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.Header.Get("Authorization"), "Credential=base-key/") ||
			r.FormValue("Action") != "AssumeRole" {
			http.Error(w, "bad STS request", http.StatusForbidden)
			return
		}
		role := r.FormValue("RoleArn")
		user := ""
		switch role {
		case "arn:aws:iam::000000000001:role/LakeA":
			requestsA.Add(1)
			user = "LakeA"
		case "arn:aws:iam::000000000001:role/LakeB":
			requestsB.Add(1)
			user = "LakeB"
		default:
			http.Error(w, "forbidden role", http.StatusForbidden)
			return
		}
		w.Header().Set("Content-Type", "text/xml")
		fmt.Fprintf(w, `<AssumeRoleResponse xmlns="https://sts.amazonaws.com/doc/2011-06-15/"><AssumeRoleResult><Credentials>
<AccessKeyId>%s</AccessKeyId><SecretAccessKey>test-role-secret</SecretAccessKey><SessionToken>%s-session</SessionToken><Expiration>%s</Expiration>
</Credentials></AssumeRoleResult><ResponseMetadata><RequestId>fixture</RequestId></ResponseMetadata></AssumeRoleResponse>`,
			user, user, time.Now().Add(time.Hour).UTC().Format(time.RFC3339))
	}))
	defer stsServer.Close()
	s3Server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s3Requests.Add(1)
		var user string
		switch r.URL.Path {
		case "/bucket/a/test":
			user = "LakeA"
		case "/bucket/b/test":
			user = "LakeB"
		default:
			http.NotFound(w, r)
			return
		}
		if !strings.Contains(r.Header.Get("Authorization"), "Credential="+user+"/") ||
			r.Header.Get("X-Amz-Security-Token") != user+"-session" {
			http.Error(w, "wrong S3 identity", http.StatusForbidden)
			return
		}
		w.Header().Set("ETag", `"fixture-etag"`)
		http.ServeContent(w, r, "test", time.Now(), strings.NewReader(user))
	}))
	defer s3Server.Close()
	t.Setenv("AWS_ENDPOINT_URL_STS", stsServer.URL)
	t.Setenv("AWS_ENDPOINT_URL_S3", s3Server.URL)
	t.Setenv("AWS_ACCESS_KEY_ID", "base-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "base-secret")
	t.Setenv("AWS_SESSION_TOKEN", "")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	config.UpdateGlobal(func(c *config.Config) {
		c.Iceberg.FooterCache = true
		c.Iceberg.StorageProfiles = map[string]config.IcebergStorageProfile{
			"a":      {Catalog: "lake_a", DataRoot: "s3://bucket/a", RoleARN: "arn:aws:iam::000000000001:role/LakeA", Region: "us-east-1"},
			"b":      {Catalog: "lake_b", DataRoot: "s3://bucket/b", RoleARN: "arn:aws:iam::000000000001:role/LakeB", Region: "us-east-1"},
			"denied": {Catalog: "lake_no", DataRoot: "s3://bucket/a", RoleARN: "arn:aws:iam::000000000001:role/Denied", Region: "us-east-1"},
		}
	})
	a := config.IcebergCatalog{CatalogName: "lake_a", DataRoot: "s3://bucket/a/", StorageProfile: "a"}
	b := config.IcebergCatalog{CatalogName: "lake_b", DataRoot: "s3://bucket/b", StorageProfile: "b"}
	read := func(cfg config.IcebergCatalog, object, expected string) *rootedIcebergIO {
		fs, closer, err := openDataRoot(context.Background(), cfg)
		require.NoError(t, err)
		defer closer.Close()
		f, err := fs.Open(object)
		require.NoError(t, err)
		defer f.Close()
		got := make([]byte, len(expected))
		_, err = f.ReadAt(got, 0)
		require.NoError(t, err)
		require.Equal(t, expected, string(got))
		return fs
	}
	fsA := read(a, "s3://bucket/a/test", "LakeA")
	fsB := read(b, "s3://bucket/b/test", "LakeB")
	require.NotEqual(t, fsA.endpointScope, fsB.endpointScope)
	read(a, "s3://bucket/a/test", "LakeA")
	require.EqualValues(t, 1, requestsA.Load())
	require.EqualValues(t, 1, requestsB.Load())
	fsA.credentials.(*aws.CredentialsCache).Invalidate()
	read(a, "s3://bucket/a/test", "LakeA")
	require.EqualValues(t, 2, requestsA.Load())
	require.EqualValues(t, 1, requestsB.Load())
	before := s3Requests.Load()
	wrong := a
	wrong.StorageProfile = "b"
	_, _, err := openDataRoot(context.Background(), wrong)
	require.Error(t, err)
	wrong = a
	wrong.DataRoot = "s3://bucket/b"
	_, _, err = openDataRoot(context.Background(), wrong)
	require.Error(t, err)

	no := config.IcebergCatalog{CatalogName: "lake_no", DataRoot: "s3://bucket/a", StorageProfile: "denied"}
	fs, closer, err := openDataRoot(context.Background(), no)
	require.NoError(t, err)
	defer closer.Close()
	_, err = fs.Open("s3://bucket/a/test")
	require.Error(t, err)
	require.Equal(t, before, s3Requests.Load(), "a denied role must not fall back to the base S3 identity")
}

type hmsHAFixture struct {
	hive_metastore.ThriftHiveMetastore
	requests atomic.Int32
}

func (h *hmsHAFixture) GetAllDatabases(context.Context) ([]string, error) {
	h.requests.Add(1)
	return []string{"default"}, nil
}

func (*hmsHAFixture) GetTableReq(context.Context, *hive_metastore.GetTableRequest) (*hive_metastore.GetTableResult_, error) {
	return nil, hive_metastore.NewNoSuchObjectException()
}

func TestIcebergHMSHAFailover(t *testing.T) {
	// Simulate a stuck endpoint that accepts TCP but never answers the RPC.
	// The attempt timeout must leave time for the backup.
	broken, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer broken.Close()
	var brokenCount atomic.Int32
	go func() {
		for {
			conn, err := broken.Accept()
			if err != nil {
				return
			}
			brokenCount.Add(1)
			go func() {
				defer conn.Close()
				var b [4096]byte
				for {
					if _, err := conn.Read(b[:]); err != nil {
						return
					}
				}
			}()
		}
	}()
	fixture := &hmsHAFixture{}
	socket, err := thrift.NewTServerSocket("127.0.0.1:0")
	require.NoError(t, err)
	require.NoError(t, socket.Listen())
	server := thrift.NewTSimpleServer4(hive_metastore.NewThriftHiveMetastoreProcessor(fixture), socket,
		thrift.NewTTransportFactory(), thrift.NewTBinaryProtocolFactoryConf(nil))
	done := make(chan error, 1)
	go func() { done <- server.Serve() }()
	defer func() {
		require.NoError(t, server.Stop())
		require.NoError(t, <-done)
	}()
	cfg := config.IcebergCatalog{URI: "thrift://" + broken.Addr().String() + ",thrift://" + socket.Addr().String(),
		Namespace: []string{"default"}, DataRoot: "s3://iceberg-smoke/prefix"}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	ctx, catalog, closeCatalog, err := Open(ctx, cfg)
	require.NoError(t, err)
	defer closeCatalog()
	names, err := catalog.Namespaces(ctx)
	require.NoError(t, err)
	require.Equal(t, []string{"default"}, names)
	_, err = catalog.reader.LoadTable(ctx, []string{"default", "missing"})
	require.ErrorContains(t, err, "table does not exist")
	require.EqualValues(t, 1, brokenCount.Load(), "not-found is a semantic response, not a failover signal")
	require.EqualValues(t, 1, fixture.requests.Load())
}

func TestIcebergKerberosSASLIntegrity(t *testing.T) {
	key := types.EncryptionKey{KeyType: 18, KeyValue: bytes.Repeat([]byte{8}, 32)}
	req := hiveAPRequest{key: key, auth: types.Authenticator{SeqNumber: 29}}
	rep := messages.EncAPRepPart{SequenceNumber: 21}
	token := gssapi.WrapToken{Flags: 1, EC: 12, SndSeqNum: 21, Payload: []byte{1, 0, 0, 0}}
	require.NoError(t, token.SetCheckSum(key, keyusage.GSSAPI_ACCEPTOR_SEAL))
	challenge, err := token.Marshal()
	require.NoError(t, err)
	signed, err := hiveSASLResponse(challenge, rep, req)
	require.NoError(t, err)
	var response gssapi.WrapToken
	require.NoError(t, response.Unmarshal(signed, false))
	ok, err := response.Verify(key, keyusage.GSSAPI_INITIATOR_SEAL)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, []byte{1, 0, 0, 0}, response.Payload)
	require.EqualValues(t, 29, response.SndSeqNum)

	challenge[len(challenge)-1] ^= 1
	_, err = hiveSASLResponse(challenge, rep, req)
	require.ErrorIs(t, err, errHMSKerberos)
	_, err = readHMSSASL(bytes.NewReader([]byte{hmsSASLOK, 0x7f, 0xff, 0xff, 0xff}), hmsSASLOK)
	require.ErrorIs(t, err, errHMSKerberos)
}

func TestIcebergLiveKerberos(t *testing.T) {
	uri := os.Getenv("TILAKE_HMS_KERBEROS_URI")
	if uri == "" {
		t.Skip("set TILAKE_HMS_KERBEROS_URI to a live Kerberos HMS smoke deployment")
	}
	profile := config.IcebergCatalogAuthProfile{URI: uri, KerberosPrincipal: os.Getenv("TILAKE_HMS_KERBEROS_PRINCIPAL"),
		KerberosKeytab: os.Getenv("TILAKE_HMS_KERBEROS_KEYTAB"), KerberosConfig: os.Getenv("TILAKE_HMS_KERBEROS_CONFIG")}
	defer config.RestoreFunc()()
	config.UpdateGlobal(func(c *config.Config) {
		c.Iceberg.AuthProfiles = map[string]config.IcebergCatalogAuthProfile{"kerb": profile}
	})
	cfg := config.IcebergCatalog{URI: uri, DataRoot: "s3://iceberg-smoke/prefix", AuthProfile: "kerb"}
	ctx, catalog, closeCatalog, err := Open(context.Background(), cfg)
	require.NoError(t, err)
	defer closeCatalog()
	ns, err := catalog.Namespaces(ctx)
	require.NoError(t, err)
	require.Contains(t, ns, "default")
}
