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
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/privilege"
)

// ErrReadOnly is returned for statements that cannot operate on a mapped schema.
var ErrReadOnly = errors.New("the Iceberg schema is read-only")

// Mapping resolves a SQL-managed or configured namespace for the schema snapshot.
func Mapping(is infoschema.InfoSchema, name model.CIStr) (config.IcebergCatalog, bool) {
	if is.SchemaExists(name) {
		return config.IcebergCatalog{}, false
	}
	for _, catalog := range is.IcebergCatalogs() {
		for _, mapping := range catalog.Mappings {
			if mapping.Schema.L == name.L {
				return managedConfig(catalog, &mapping), true
			}
		}
	}
	cfg, mapped := config.GetGlobalConfig().Iceberg.LookupSchema(name.L)
	return cfg, mapped
}

// SchemaAliases lists configured and SQL-managed external database names.
func SchemaAliases(is infoschema.InfoSchema) []string {
	aliases := config.GetGlobalConfig().Iceberg.SchemaAliases()
	seen := make(map[string]struct{}, len(aliases))
	for _, alias := range aliases {
		seen[strings.ToLower(alias)] = struct{}{}
	}
	for _, catalog := range is.IcebergCatalogs() {
		for _, mapping := range catalog.Mappings {
			if _, exists := seen[mapping.Schema.L]; !exists {
				aliases = append(aliases, mapping.Schema.O)
			}
		}
	}
	return aliases
}

// DBIsVisible uses a SQL mapping's identity for table grants on its database.
func DBIsVisible(checker privilege.Manager, roles []*auth.RoleIdentity, cfg config.IcebergCatalog, db string) bool {
	if cfg.MappingID != 0 {
		return checker.IcebergDBIsVisible(roles, db, cfg.MappingID)
	}
	return checker.DBIsVisible(roles, db)
}

func managedConfig(catalog *metamodel.IcebergCatalogInfo, mapping *metamodel.IcebergNamespace) config.IcebergCatalog {
	cfg := config.IcebergCatalog{
		Schema: catalog.Name.O, CatalogName: catalog.Name.O, URI: catalog.URI, Warehouse: catalog.Warehouse,
		DataRoot: catalog.DataRoot, AuthProfile: catalog.AuthProfile,
	}
	if mapping != nil {
		cfg.Schema = mapping.Schema.O
		cfg.Namespace = mapping.Namespace
		cfg.MappingID = mapping.ID
	}
	return cfg
}

// Qualified resolves a SQL Catalog name and its exact remote namespace.
func Qualified(is infoschema.InfoSchema, name model.CIStr, namespace string) (config.IcebergCatalog, error) {
	for _, info := range is.IcebergCatalogs() {
		if info.Name.L != name.L {
			continue
		}
		cfg := managedConfig(info, nil)
		cfg.CatalogSourceID = info.SourceIdentity()
		if namespace != "" {
			if !config.ValidIcebergIdentifier(namespace) {
				return config.IcebergCatalog{}, errors.New("invalid Iceberg namespace")
			}
			cfg.Schema = namespace
			cfg.Namespace = []string{namespace}
			cfg.PrivilegeDB = privilege.IcebergCatalogGrantDBPrefix +
				identityDigest([]string{strconv.FormatInt(cfg.CatalogSourceID, 10), namespace}, 32)
		}
		return cfg, nil
	}
	return config.IcebergCatalog{}, fmt.Errorf("Iceberg Catalog %q does not exist", name.O)
}

// GrantDB returns the database scope used by privilege checks.
func GrantDB(cfg config.IcebergCatalog) string {
	if cfg.PrivilegeDB != "" {
		return cfg.PrivilegeDB
	}
	return cfg.Schema
}

// ValidateManagedCatalog checks a candidate connection and the mapped namespaces
// before publishing its SQL DDL revision.
func ValidateManagedCatalog(ctx context.Context, info *metamodel.IcebergCatalogInfo) error {
	cfg := managedConfig(info, nil)
	if err := cfg.ValidateManagedCatalog(); err != nil {
		return err
	}
	for i := range info.Mappings {
		if err := managedConfig(info, &info.Mappings[i]).ValidateManagedCatalog(); err != nil {
			return err
		}
	}
	ctx, catalog, closeCatalog, err := Open(ctx, cfg)
	if err != nil {
		return err
	}
	defer closeCatalog()
	for _, mapping := range info.Mappings {
		if _, err := catalog.rest.LoadNamespaceProperties(ctx, mapping.Namespace); err != nil {
			return catalogError(ctx, "check namespace")
		}
	}
	return nil
}

// Catalog resolves names within the configured namespace.
type Catalog struct {
	cfg  config.IcebergCatalog
	rest *rest.Catalog
}

// Open connects to the configured Catalog and bounds the metadata operation.
func Open(ctx context.Context, cfg config.IcebergCatalog) (context.Context, *Catalog, func(), error) {
	var token string
	if cfg.AuthProfile != "" {
		file, err := config.GetGlobalConfig().Iceberg.ManagedCatalogTokenFile(cfg.AuthProfile, cfg.URI)
		if err != nil {
			return ctx, nil, nil, err
		}
		cfg.TokenFile = file
	}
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

func readCatalogTokenFile(file, scope string) (string, error) {
	// Read the file for each Catalog connection so atomic replacement rotates the token.
	data, err := os.ReadFile(file)
	if err != nil {
		return "", fmt.Errorf("%s token file could not be read", scope)
	}
	token := strings.TrimSpace(string(data))
	if token == "" {
		return "", fmt.Errorf("%s token file is empty", scope)
	}
	return token, nil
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

// Namespaces lists the top-level namespaces addressable in SQL.
func (c *Catalog) Namespaces(ctx context.Context) ([]string, error) {
	raw, err := c.rest.ListNamespaces(ctx, nil)
	if err != nil {
		return nil, catalogError(ctx, "list namespaces")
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
	if c.cfg.PrivilegeDB != "" {
		identity := []string{c.cfg.PrivilegeDB, tbl.Metadata().TableUUID().String()}
		return privilege.IcebergTableGrantPrefix + identityDigest(identity, 32)
	}
	identity := append([]string{c.cfg.URI, c.cfg.Warehouse}, c.cfg.Namespace...)
	identity = append(identity, tbl.Metadata().TableUUID().String())
	if c.cfg.MappingID != 0 {
		// Leave room for the binding prefix in mysql.tables_priv.Table_name.
		return privilege.IcebergMappingGrantPrefix(c.cfg.MappingID) + identityDigest(identity, 20)
	}
	return privilege.IcebergTableGrantPrefix + identityDigest(identity, 32)
}

func identityDigest(identity []string, bytes int) string {
	encoded, _ := json.Marshal(identity)
	digest := sha256.Sum256(encoded)
	return base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(digest[:bytes])
}
