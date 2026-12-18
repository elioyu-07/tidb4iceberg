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
	"crypto/sha256"
	"encoding/base32"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/rest"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/infoschema"
	metamodel "github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/privilege"
)

// ErrReadOnly is returned for statements that cannot operate on a read-only lake table.
var ErrReadOnly = errors.New("the Iceberg schema is read-only")

// Qualified resolves a SQL Catalog name and its exact remote namespace.
func Qualified(is infoschema.InfoSchema, name model.CIStr, namespace string) (config.IcebergCatalog, error) {
	for _, info := range is.IcebergCatalogs() {
		if info.Name.L != name.L {
			continue
		}
		if info.SourceID <= 0 {
			return config.IcebergCatalog{}, fmt.Errorf("Iceberg Catalog %q has no source identity", info.Name.O)
		}
		cfg := config.IcebergCatalog{
			CatalogName: info.Name.O, SourceID: info.SourceID, URI: info.URI, Warehouse: info.Warehouse,
			DataRoot: info.DataRoot, AuthProfile: info.AuthProfile, StorageProfile: info.StorageProfile,
		}
		if namespace != "" {
			if cfg.IsHiveMetastore() {
				namespace = strings.ToLower(namespace)
			}
			if !config.ValidIcebergIdentifier(namespace) {
				return config.IcebergCatalog{}, errors.New("invalid Iceberg namespace")
			}
			cfg.Namespace = []string{namespace}
			cfg.PrivilegeDB = privilege.ExternalNamespaceGrantDB(strconv.FormatInt(info.SourceID, 10), namespace)
		}
		return cfg, nil
	}
	return config.IcebergCatalog{}, fmt.Errorf("Iceberg Catalog %q does not exist", name.O)
}

// StatementTableKey identifies one table lookup in a qualified SQL Catalog.
// It is not the persisted grant identity and does not select a snapshot.
type StatementTableKey struct {
	SourceID         int64
	Namespace, Table string
}

// StatementKey uses the namespace returned by Qualified and the same
// case-insensitive SQL table lookup as Resolve. REST namespace case is retained.
func StatementKey(cfg config.IcebergCatalog, name model.CIStr) StatementTableKey {
	return StatementTableKey{SourceID: cfg.SourceID, Namespace: strings.Join(cfg.Namespace, "\x00"), Table: name.L}
}

// ValidateManagedCatalog checks the connection before publishing SQL DDL.
func ValidateManagedCatalog(ctx context.Context, info *metamodel.IcebergCatalogInfo) error {
	cfg := config.IcebergCatalog{
		CatalogName: info.Name.O, URI: info.URI, Warehouse: info.Warehouse,
		DataRoot: info.DataRoot, AuthProfile: info.AuthProfile, StorageProfile: info.StorageProfile,
	}
	if err := cfg.ValidateManagedCatalog(); err != nil {
		return err
	}
	if cfg.StorageProfile != "" {
		storageCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		rooted, closer, err := openDataRoot(storageCtx, cfg)
		if err != nil {
			return err
		}
		defer closer.Close()
		// Verify that the role can be acquired before publishing. A bucket
		// listing is not required: a read-only policy may forbid it.
		if _, err := rooted.credentials.Retrieve(storageCtx); err != nil {
			return errors.New("Iceberg S3 storage role could not be assumed")
		}
	}
	operationCtx, connection, closeCatalog, err := Open(ctx, cfg)
	if err != nil {
		return err
	}
	defer closeCatalog()
	if cfg.IsHiveMetastore() {
		_, err = connection.Namespaces(operationCtx)
	}
	return err
}

type catalogReader interface {
	ListNamespaces(context.Context, table.Identifier) ([]table.Identifier, error)
	ListTables(context.Context, table.Identifier) iter.Seq2[table.Identifier, error]
	LoadTable(context.Context, table.Identifier) (*table.Table, error)
}

// Catalog resolves names within the configured namespace.
type Catalog struct {
	cfg    config.IcebergCatalog
	reader catalogReader
}

// Open connects to the configured Catalog and bounds the metadata operation.
func Open(ctx context.Context, cfg config.IcebergCatalog) (context.Context, *Catalog, func(), error) {
	var profile config.IcebergCatalogAuthProfile
	if cfg.AuthProfile != "" {
		var err error
		profile, err = config.GetGlobalConfig().Iceberg.ManagedCatalogAuth(cfg.AuthProfile, cfg.URI)
		if err != nil {
			return ctx, nil, nil, err
		}
	}
	if cfg.IsHiveMetastore() {
		return openHiveCatalog(ctx, cfg, profile)
	}
	if profile.OAuth2TokenURL != "" {
		return openRESTCatalog(ctx, cfg, catalogTransport{oauth: oauthSource(profile)})
	}
	var token string
	if profile.TokenFile != "" {
		var err error
		token, err = readIcebergSecret(profile.TokenFile)
		switch {
		case errors.Is(err, errEmptyIcebergSecret):
			return ctx, nil, nil, errors.New("Iceberg Catalog token file is empty")
		case err != nil || !validCatalogBearer(token):
			return ctx, nil, nil, errors.New("Iceberg Catalog token file could not be read or is invalid")
		}
	}
	return openRESTCatalog(ctx, cfg, catalogTransport{token: token})
}

func openRESTCatalog(ctx context.Context, cfg config.IcebergCatalog, transport catalogTransport) (context.Context, *Catalog, func(), error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	origin, err := url.Parse(cfg.URI)
	if err != nil {
		cancel()
		return ctx, nil, nil, errors.New("invalid Iceberg REST Catalog URI")
	}
	transport.origin = origin
	transport.basePath = strings.TrimSuffix(origin.EscapedPath(), "/") + "/v1/"
	if origin.Scheme != "https" && (transport.token != "" || transport.oauth != nil) {
		cancel()
		return ctx, nil, nil, errors.New("Iceberg REST Catalog bearer authentication requires HTTPS")
	}
	remote, err := rest.NewCatalog(ctx, cfg.CatalogName, cfg.URI, rest.WithWarehouseLocation(cfg.Warehouse), rest.WithCustomTransport(transport))
	if err != nil {
		safeErr := catalogError(ctx, cfg, "connect")
		cancel()
		return ctx, nil, nil, safeErr
	}
	return ctx, &Catalog{cfg: cfg, reader: remote}, func() {
		_ = remote.Close()
		cancel()
	}, nil
}

type catalogTransport struct {
	origin   *url.URL
	basePath string
	token    string
	oauth    *catalogOAuthSource
}

func (t catalogTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Scheme != t.origin.Scheme || !strings.EqualFold(req.URL.Host, t.origin.Host) ||
		req.URL.User != nil || !strings.HasPrefix(req.URL.EscapedPath(), t.basePath) {
		return nil, errors.New("Iceberg REST Catalog request leaves the configured origin")
	}
	if req.Method != http.MethodGet {
		return nil, errors.New("Iceberg REST Catalog method or path is forbidden")
	}
	req = req.Clone(req.Context())
	req.Header.Del("Authorization")
	// TiLake uses its own S3 credentials and does not consume delegated
	// storage credentials. The SDK requests vending by default, which can
	// make an otherwise-authorized metadata read fail on the Catalog.
	req.Header.Del("X-Iceberg-Access-Delegation")
	token := t.token
	var err error
	if t.oauth != nil {
		token, err = t.oauth.accessToken(req.Context())
		if err != nil {
			return nil, err
		}
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultTransport.RoundTrip(req)
	if err == nil && resp.StatusCode == http.StatusUnauthorized && t.oauth != nil {
		resp.Body.Close()
		t.oauth.invalidate(token)
		token, err = t.oauth.accessToken(req.Context())
		if err != nil {
			return nil, err
		}
		retry := req.Clone(req.Context())
		retry.Header.Set("Authorization", "Bearer "+token)
		resp, err = http.DefaultTransport.RoundTrip(retry)
	}
	if err == nil && resp.StatusCode >= 300 && resp.StatusCode < 400 {
		resp.Body.Close()
		return nil, errors.New("Iceberg REST Catalog redirects are disabled")
	}
	return resp, err
}

func catalogError(ctx context.Context, cfg config.IcebergCatalog, operation string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// Remote error payloads and request URLs may contain storage credentials.
	if cfg.IsHiveMetastore() {
		return fmt.Errorf("Iceberg Hive Metastore Catalog %s failed", operation)
	}
	return fmt.Errorf("Iceberg REST Catalog %s failed", operation)
}

// Namespaces lists the top-level namespaces addressable in SQL.
func (c *Catalog) Namespaces(ctx context.Context) ([]string, error) {
	raw, err := c.reader.ListNamespaces(ctx, nil)
	if err != nil {
		return nil, catalogError(ctx, c.cfg, "list namespaces")
	}
	var names []string
	for _, ident := range raw {
		if len(ident) == 1 && config.ValidIcebergIdentifier(ident[0]) {
			names = append(names, ident[0])
		}
	}
	slices.Sort(names)
	return slices.Compact(names), nil
}

// Names lists tables visible in this namespace, retaining the Catalog's spelling.
func (c *Catalog) Names(ctx context.Context) ([]model.CIStr, error) {
	names := make([]model.CIStr, 0, 20)
	seen := make(map[string]string)
	for ident, err := range c.reader.ListTables(ctx, c.cfg.Namespace) {
		if err != nil {
			return nil, catalogError(ctx, c.cfg, "list tables")
		}
		if len(ident) != len(c.cfg.Namespace)+1 || !slices.Equal(ident[:len(ident)-1], c.cfg.Namespace) {
			return nil, errors.New("Iceberg Catalog returned a table outside the requested namespace")
		}
		name := model.NewCIStr(ident[len(ident)-1])
		if !config.ValidIcebergIdentifier(name.O) {
			continue
		}
		if prior, exists := seen[name.L]; exists {
			if prior != name.O {
				return nil, fmt.Errorf("Iceberg table names %q and %q collide in TiDB", prior, name.O)
			}
			continue
		}
		seen[name.L] = name.O
		names = append(names, name)
	}
	return names, nil
}

// FindVisibleTable returns the exact name of a table whose live identity passes
// allowed. A candidate only changes the load order after the normal listing has
// verified its spelling and ruled out case collisions.
func (c *Catalog) FindVisibleTable(ctx context.Context, namespace []string, scope, candidate string, allowed func(name, key string) bool) string {
	scoped := *c
	scoped.cfg.Namespace = namespace
	scoped.cfg.PrivilegeDB = scope
	names, err := scoped.Names(ctx)
	if err != nil {
		return ""
	}

	check := func(ctx context.Context, name model.CIStr) (visible, checked bool) {
		tbl, err := scoped.Load(ctx, name)
		if err != nil || ctx.Err() != nil {
			return false, false
		}
		return allowed(name.O, scoped.PrivilegeKey(tbl)), true
	}

	skip := -1
	if candidate != "" && ctx.Err() == nil {
		if i := slices.IndexFunc(names, func(name model.CIStr) bool { return name.O == candidate }); i > 0 {
			// A slow speculative lookup should not use up the deadline before
			// other tables can be checked. Retry a failed probe in normal order
			// with the original deadline; it did not establish a live identity.
			budget := 250 * time.Millisecond
			if deadline, ok := ctx.Deadline(); ok {
				budget = min(budget, time.Until(deadline)/10)
			}
			if budget > 0 {
				probeCtx, cancel := context.WithTimeout(ctx, budget)
				visible, checked := check(probeCtx, names[i])
				cancel()
				if visible {
					return names[i].O
				}
				if checked {
					skip = i
				}
			}
		}
	}
	for i, name := range names {
		if ctx.Err() != nil {
			break
		}
		if i != skip {
			if visible, _ := check(ctx, name); visible {
				return name.O
			}
		}
	}
	return ""
}

// Resolve binds a SQL table name to the current catalog table and its UUID.
func (c *Catalog) Resolve(ctx context.Context, name model.CIStr) (*table.Table, error) {
	if c.cfg.IsHiveMetastore() {
		return c.Load(ctx, model.NewCIStr(name.L))
	}
	names, err := c.Names(ctx)
	if err != nil {
		return nil, err
	}
	for _, candidate := range names {
		if candidate.L == name.L {
			return c.Load(ctx, candidate)
		}
	}
	return nil, infoschema.ErrTableNotExists.GenWithStackByArgs(strings.Join(c.cfg.Namespace, "."), name.O)
}

// Load reads metadata for an exact name returned by Names.
func (c *Catalog) Load(ctx context.Context, name model.CIStr) (*table.Table, error) {
	ident := append(slices.Clone(c.cfg.Namespace), name.O)
	tbl, err := c.reader.LoadTable(ctx, ident)
	if errors.Is(err, catalog.ErrNoSuchTable) {
		return nil, infoschema.ErrTableNotExists.GenWithStackByArgs(strings.Join(c.cfg.Namespace, "."), name.O)
	}
	if errors.Is(err, errIcebergPath) {
		return nil, errIcebergPath
	}
	if err != nil {
		return nil, catalogError(ctx, c.cfg, "load table")
	}
	if tbl.Metadata().TableUUID() == uuid.Nil {
		return nil, errors.New("Iceberg table metadata has no UUID")
	}
	root, err := c.cfg.DataRootURL()
	if err != nil {
		return nil, err
	}
	if _, err := locationInDataRoot(root, tbl.MetadataLocation()); err != nil {
		return nil, err
	}
	return tbl, nil
}

// PrivilegeKey binds a table grant to the configured catalog and Iceberg UUID.
func (c *Catalog) PrivilegeKey(tbl *table.Table) string {
	return privilege.ExternalTableGrantKey(c.cfg.PrivilegeDB, tbl.Metadata().TableUUID().String())
}

// identityDigest scopes object reads and footer caches without coupling their
// lifetime to the separately persisted SQL grant identity.
func identityDigest(identity []string, bytes int) string {
	encoded, _ := json.Marshal(identity)
	digest := sha256.Sum256(encoded)
	return base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(digest[:bytes])
}
