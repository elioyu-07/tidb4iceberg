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
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/rest"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/privilege"
)

// ErrReadOnly is returned for statements that cannot operate on a mapped schema.
var ErrReadOnly = errors.New("the Iceberg schema is read-only")

// Mapping returns an active mapping only when a native schema does not own the name.
func Mapping(is infoschema.InfoSchema, name model.CIStr) (config.IcebergCatalog, bool) {
	cfg, mapped := config.GetGlobalConfig().Iceberg.LookupSchema(name.L)
	return cfg, mapped && !is.SchemaExists(name)
}

// Catalog resolves names within the configured namespace.
type Catalog struct {
	cfg  config.IcebergCatalog
	rest *rest.Catalog
}

// Open connects to the configured Catalog and bounds the metadata operation.
func Open(ctx context.Context, cfg config.IcebergCatalog) (context.Context, *Catalog, func(), error) {
	var token string
	if cfg.CatalogName == "" {
		token = os.Getenv("TIDB_ICEBERG_CATALOG_TOKEN")
	} else if cfg.TokenFile != "" {
		var err error
		token, err = readCatalogTokenFile(cfg.TokenFile, "Iceberg named Catalog")
		if err != nil {
			return ctx, nil, nil, err
		}
	}
	return openCatalog(ctx, cfg, false, token)
}

func openCatalog(ctx context.Context, cfg config.IcebergCatalog, create bool, token string) (context.Context, *Catalog, func(), error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	origin, err := url.Parse(cfg.URI)
	if err != nil {
		cancel()
		return ctx, nil, nil, errors.New("invalid Iceberg REST Catalog URI")
	}
	transport := catalogTransport{
		origin:   origin,
		basePath: strings.TrimSuffix(origin.EscapedPath(), "/") + "/v1/",
		token:    token,
	}
	if create {
		transport.createPath = "/namespaces/" + strings.Join(cfg.Namespace, "\x1f") + "/tables"
	}
	if origin.Scheme != "https" && transport.token != "" {
		cancel()
		return ctx, nil, nil, errors.New("Iceberg REST Catalog bearer authentication requires HTTPS")
	}
	remote, err := rest.NewCatalog(ctx, cfg.Schema, cfg.URI, rest.WithWarehouseLocation(cfg.Warehouse), rest.WithCustomTransport(transport))
	if err != nil {
		safeErr := catalogError(ctx, "connect")
		cancel()
		return ctx, nil, nil, safeErr
	}
	return ctx, &Catalog{cfg: cfg, rest: remote}, func() {
		_ = remote.Close()
		cancel()
	}, nil
}

type catalogTransport struct {
	origin     *url.URL
	basePath   string
	createPath string
	token      string
}

func (t catalogTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Scheme != t.origin.Scheme || !strings.EqualFold(req.URL.Host, t.origin.Host) ||
		req.URL.User != nil || !strings.HasPrefix(req.URL.EscapedPath(), t.basePath) {
		return nil, errors.New("Iceberg REST Catalog request leaves the configured origin")
	}
	create := req.Method == http.MethodPost && t.createPath != "" && req.URL.RawQuery == "" &&
		strings.HasSuffix(req.URL.Path, t.createPath)
	if req.Method != http.MethodGet && !create {
		return nil, errors.New("Iceberg REST Catalog method or path is forbidden")
	}
	req = req.Clone(req.Context())
	req.Header.Del("Authorization")
	if t.token != "" {
		req.Header.Set("Authorization", "Bearer "+t.token)
	}
	resp, err := http.DefaultTransport.RoundTrip(req)
	if err == nil && resp.StatusCode >= 300 && resp.StatusCode < 400 {
		resp.Body.Close()
		return nil, errors.New("Iceberg REST Catalog redirects are disabled")
	}
	return resp, err
}

func catalogError(ctx context.Context, operation string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// Remote error payloads and request URLs may contain storage credentials.
	return fmt.Errorf("Iceberg REST Catalog %s failed", operation)
}

// Names lists tables visible in this namespace, retaining the Catalog's spelling.
func (c *Catalog) Names(ctx context.Context) ([]model.CIStr, error) {
	names := make([]model.CIStr, 0, 20)
	seen := make(map[string]string)
	for ident, err := range c.rest.ListTables(ctx, c.cfg.Namespace) {
		if err != nil {
			return nil, catalogError(ctx, "list tables")
		}
		if len(ident) != len(c.cfg.Namespace)+1 || !slices.Equal(ident[:len(ident)-1], c.cfg.Namespace) {
			return nil, errors.New("Iceberg REST Catalog returned a table outside the mapped namespace")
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

// Resolve binds a SQL table name to the current catalog table and its UUID.
func (c *Catalog) Resolve(ctx context.Context, name model.CIStr) (*table.Table, error) {
	names, err := c.Names(ctx)
	if err != nil {
		return nil, err
	}
	for _, candidate := range names {
		if candidate.L == name.L {
			return c.Load(ctx, candidate)
		}
	}
	return nil, infoschema.ErrTableNotExists.GenWithStackByArgs(c.cfg.Schema, name.O)
}

// Load reads metadata for an exact name returned by Names.
func (c *Catalog) Load(ctx context.Context, name model.CIStr) (*table.Table, error) {
	ident := append(slices.Clone(c.cfg.Namespace), name.O)
	tbl, err := c.rest.LoadTable(ctx, ident)
	if errors.Is(err, catalog.ErrNoSuchTable) {
		return nil, infoschema.ErrTableNotExists.GenWithStackByArgs(c.cfg.Schema, name.O)
	}
	if err != nil {
		return nil, catalogError(ctx, "load table")
	}
	if tbl.Metadata().TableUUID() == uuid.Nil {
		return nil, errors.New("Iceberg table metadata has no UUID")
	}
	if c.cfg.CatalogName != "" {
		root, err := c.cfg.DataRootURL()
		if err != nil {
			return nil, err
		}
		if _, err := locationInDataRoot(root, tbl.MetadataLocation()); err != nil {
			return nil, err
		}
	}
	return tbl, nil
}

// PrivilegeKey binds a table grant to the configured catalog and Iceberg UUID.
func (c *Catalog) PrivilegeKey(tbl *table.Table) string {
	identity := append([]string{c.cfg.URI, c.cfg.Warehouse}, c.cfg.Namespace...)
	identity = append(identity, tbl.Metadata().TableUUID().String())
	encoded, _ := json.Marshal(identity)
	digest := sha256.Sum256(encoded)
	// Native table checks reject keys in this reserved privilege namespace.
	return privilege.IcebergTableGrantPrefix + base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(digest[:])
}
