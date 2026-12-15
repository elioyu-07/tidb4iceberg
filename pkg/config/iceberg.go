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

package config

import (
	"fmt"
	"net"
	"net/url"
	"path"
	"strings"
	"unicode/utf8"
)

// IcebergCatalog configures REST Catalog access and an optional SQL schema mapping.
type IcebergCatalog struct {
	ReadConcurrency  int      `toml:"read-concurrency" json:"read-concurrency"`
	Schema           string   `toml:"schema" json:"schema"`
	URI              string   `toml:"uri" json:"uri"`
	Namespace        []string `toml:"namespace" json:"namespace"`
	Warehouse        string   `toml:"warehouse" json:"warehouse"`
	DataRoot         string   `toml:"data-root" json:"data-root"`
	AllowCreateTable bool     `toml:"allow-create-table" json:"allow-create-table"`

	RegisteredCatalogURI       string `toml:"registered-catalog-uri" json:"registered-catalog-uri"`
	RegisteredCatalogTokenFile string `toml:"registered-catalog-token-file" json:"registered-catalog-token-file"`

	Catalogs     map[string]IcebergNamedCatalog       `toml:"catalogs" json:"catalogs"`
	AuthProfiles map[string]IcebergCatalogAuthProfile `toml:"auth-profiles" json:"auth-profiles"`

	// CatalogName and TokenFile are populated when resolving a named Catalog's namespace.
	CatalogName string `toml:"-" json:"-"`
	TokenFile   string `toml:"-" json:"-"`
	AuthProfile string `toml:"-" json:"-"`
	MappingID   int64  `toml:"-" json:"-"`
}

// IcebergCatalogAuthProfile binds a deployment-managed credential to one REST URL.
type IcebergCatalogAuthProfile struct {
	URI       string `toml:"uri" json:"uri"`
	TokenFile string `toml:"token-file" json:"token-file"`
}

// ManagedCatalogTokenFile resolves a SQL catalog's authorized credential reference.
func (c IcebergCatalog) ManagedCatalogTokenFile(name, uri string) (string, error) {
	profile, ok := c.AuthProfiles[name]
	if !ok {
		return "", fmt.Errorf("unknown Iceberg Catalog auth profile %q", name)
	}
	configured, configErr := parseIcebergCatalogURI(profile.URI)
	requested, requestErr := parseIcebergCatalogURI(uri)
	if configErr != nil || requestErr != nil || configured.Scheme != "https" || requested.Scheme != "https" ||
		!strings.EqualFold(configured.Host, requested.Host) ||
		strings.TrimSuffix(configured.EscapedPath(), "/") != strings.TrimSuffix(requested.EscapedPath(), "/") {
		return "", fmt.Errorf("Iceberg Catalog URI does not match its auth profile")
	}
	return profile.TokenFile, nil
}

// ValidateManagedCatalog checks the options accepted by SQL Catalog DDL.
func (c IcebergCatalog) ValidateManagedCatalog() error {
	u, err := parseIcebergCatalogURI(c.URI)
	if err != nil || u.Scheme != "https" {
		return fmt.Errorf("SQL Iceberg Catalogs require a valid HTTPS REST URI")
	}
	root, err := c.DataRootURL()
	if err != nil || root.Scheme != "s3" {
		return fmt.Errorf("SQL Iceberg Catalogs require a valid s3:// data-root")
	}
	if len(c.Namespace) != 0 {
		return c.validMapping()
	}
	return nil
}

// IcebergNamedCatalog configures one connection shared by mapped namespaces.
type IcebergNamedCatalog struct {
	URI        string              `toml:"uri" json:"uri"`
	Warehouse  string              `toml:"warehouse" json:"warehouse"`
	DataRoot   string              `toml:"data-root" json:"data-root"`
	TokenFile  string              `toml:"token-file" json:"token-file"`
	Namespaces map[string][]string `toml:"namespaces" json:"namespaces"`
}

func (c IcebergNamedCatalog) mapping(name, schema string, namespace []string) IcebergCatalog {
	return IcebergCatalog{
		Schema: schema, URI: c.URI, Namespace: namespace, Warehouse: c.Warehouse,
		DataRoot: c.DataRoot, CatalogName: name, TokenFile: c.TokenFile,
	}
}

// Matches reports whether a SQL schema is configured for Iceberg.
func (c IcebergCatalog) Matches(schema string) bool {
	_, ok := c.LookupSchema(schema)
	return ok
}

// LookupSchema resolves a SQL schema to its configured Catalog namespace.
func (c IcebergCatalog) LookupSchema(schema string) (IcebergCatalog, bool) {
	schema = strings.ToLower(schema)
	if c.Schema != "" && strings.ToLower(c.Schema) == schema {
		return c, true
	}
	for name, catalog := range c.Catalogs {
		for alias, namespace := range catalog.Namespaces {
			if strings.ToLower(alias) == schema {
				return catalog.mapping(name, alias, namespace), true
			}
		}
	}
	return IcebergCatalog{}, false
}

// SchemaAliases lists the MySQL schema names exposed by the configuration.
func (c IcebergCatalog) SchemaAliases() []string {
	var aliases []string
	if c.Schema != "" {
		aliases = append(aliases, c.Schema)
	}
	for _, catalog := range c.Catalogs {
		for alias := range catalog.Namespaces {
			aliases = append(aliases, alias)
		}
	}
	return aliases
}

// IcebergReadConcurrency returns the number of file readers allowed per scan.
func (c IcebergCatalog) IcebergReadConcurrency() int {
	if c.ReadConcurrency == 0 {
		return 2
	}
	return min(max(c.ReadConcurrency, 1), 8)
}

// Valid checks the startup configuration without contacting the catalog.
func (c IcebergCatalog) Valid() error {
	if c.ReadConcurrency < 0 || c.ReadConcurrency > 8 {
		return fmt.Errorf("iceberg read-concurrency must be between 1 and 8, or 0 for the default")
	}
	if c.RegisteredCatalogURI != "" {
		u, err := parseIcebergCatalogURI(c.RegisteredCatalogURI)
		if err != nil || u.Scheme != "https" {
			return fmt.Errorf("iceberg registered-catalog-uri requires a valid HTTPS Catalog URI")
		}
	} else if c.RegisteredCatalogTokenFile != "" {
		return fmt.Errorf("iceberg registered-catalog-token-file requires registered-catalog-uri")
	}
	for name, profile := range c.AuthProfiles {
		u, err := parseIcebergCatalogURI(profile.URI)
		if !ValidIcebergIdentifier(name) || err != nil || u.Scheme != "https" || profile.TokenFile == "" {
			return fmt.Errorf("Iceberg Catalog auth profile %q requires an HTTPS REST URI and token file", name)
		}
	}
	aliases := make(map[string]struct{})
	if c.Schema != "" || c.URI != "" || len(c.Namespace) != 0 || c.Warehouse != "" || c.DataRoot != "" || c.AllowCreateTable {
		if err := c.validMapping(); err != nil {
			return err
		}
		aliases[strings.ToLower(c.Schema)] = struct{}{}
	}

	names := make(map[string]struct{})
	for name, catalog := range c.Catalogs {
		if !ValidIcebergIdentifier(name) || len(catalog.Namespaces) == 0 {
			return fmt.Errorf("iceberg named Catalog %q requires a valid name and at least one namespace", name)
		}
		lowerName := strings.ToLower(name)
		if _, duplicate := names[lowerName]; duplicate {
			return fmt.Errorf("duplicate iceberg Catalog name %q", name)
		}
		names[lowerName] = struct{}{}
		for alias, namespace := range catalog.Namespaces {
			if err := catalog.mapping(name, alias, namespace).validMapping(); err != nil {
				return fmt.Errorf("iceberg Catalog %q schema %q: %w", name, alias, err)
			}
			key := strings.ToLower(alias)
			if _, duplicate := aliases[key]; duplicate {
				return fmt.Errorf("duplicate iceberg schema alias %q", alias)
			}
			aliases[key] = struct{}{}
		}
	}
	return nil
}

func (c IcebergCatalog) validMapping() error {
	if !ValidIcebergIdentifier(c.Schema) || len(c.Namespace) == 0 {
		return fmt.Errorf("iceberg requires a valid schema alias and a namespace")
	}
	switch strings.ToLower(c.Schema) {
	case "mysql", "information_schema", "performance_schema", "metrics_schema", "sys":
		return fmt.Errorf("iceberg schema alias is reserved")
	}
	for _, part := range c.Namespace {
		if part == "" || part == "." || part == ".." || strings.ContainsAny(part, "/\\\x00\x1f") {
			return fmt.Errorf("invalid iceberg namespace component")
		}
	}
	u, err := parseIcebergCatalogURI(c.URI)
	if err != nil {
		return err
	}
	if u.Scheme != "https" && !(u.Scheme == "http" && net.ParseIP(u.Hostname()).IsLoopback()) {
		return fmt.Errorf("iceberg catalog URI requires HTTPS or a loopback HTTP address")
	}
	if c.TokenFile != "" && u.Scheme != "https" {
		return fmt.Errorf("iceberg Catalog token-file requires HTTPS")
	}
	if c.DataRoot != "" || c.AllowCreateTable || c.CatalogName != "" {
		_, err := c.DataRootURL()
		return err
	}
	return nil
}

func parseIcebergCatalogURI(uri string) (*url.URL, error) {
	u, err := url.Parse(uri)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil, fmt.Errorf("invalid iceberg catalog URI")
	}
	return u, nil
}

// DataRootURL returns the configured read-only file or S3 prefix for scans.
func (c IcebergCatalog) DataRootURL() (*url.URL, error) {
	root, err := url.Parse(c.DataRoot)
	if err != nil || root.User != nil || root.RawQuery != "" || root.ForceQuery || root.Fragment != "" || root.Opaque != "" {
		return nil, fmt.Errorf("invalid iceberg data-root")
	}
	switch root.Scheme {
	case "file":
		if root.Host != "" || !path.IsAbs(root.Path) || path.Clean(root.Path) == "/" {
			return nil, fmt.Errorf("iceberg file data-root requires an absolute directory below /")
		}
	case "s3":
		if root.Host == "" || root.Host != root.Hostname() {
			return nil, fmt.Errorf("iceberg S3 data-root requires a bucket")
		}
	default:
		return nil, fmt.Errorf("iceberg scans require data-root with a file:// or s3:// URI")
	}
	root.Path = strings.TrimSuffix(root.Path, "/")
	if root.Path != "" && path.Clean(root.Path) != root.Path {
		return nil, fmt.Errorf("iceberg data-root path must be canonical")
	}
	return root, nil
}

// ValidIcebergIdentifier accepts names that can be addressed by a TiDB SQL identifier.
func ValidIcebergIdentifier(name string) bool {
	return name != "" && name != "." && name != ".." && utf8.ValidString(name) &&
		utf8.RuneCountInString(name) <= 64 && !strings.HasSuffix(name, " ") &&
		!strings.ContainsAny(name, "/\\\x00")
}
