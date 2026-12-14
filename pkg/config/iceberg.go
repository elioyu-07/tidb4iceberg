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
	Schema           string   `toml:"schema" json:"schema"`
	URI              string   `toml:"uri" json:"uri"`
	Namespace        []string `toml:"namespace" json:"namespace"`
	Warehouse        string   `toml:"warehouse" json:"warehouse"`
	DataRoot         string   `toml:"data-root" json:"data-root"`
	AllowCreateTable bool     `toml:"allow-create-table" json:"allow-create-table"`

	RegisteredCatalogURI       string `toml:"registered-catalog-uri" json:"registered-catalog-uri"`
	RegisteredCatalogTokenFile string `toml:"registered-catalog-token-file" json:"registered-catalog-token-file"`
}

// Matches reports whether name is the configured schema alias.
func (c IcebergCatalog) Matches(name string) bool {
	return c.Schema != "" && strings.EqualFold(c.Schema, name)
}

// Valid checks the startup configuration without contacting the catalog.
func (c IcebergCatalog) Valid() error {
	if c.RegisteredCatalogURI != "" {
		u, err := parseIcebergCatalogURI(c.RegisteredCatalogURI)
		if err != nil || u.Scheme != "https" {
			return fmt.Errorf("iceberg registered-catalog-uri requires a valid HTTPS Catalog URI")
		}
	} else if c.RegisteredCatalogTokenFile != "" {
		return fmt.Errorf("iceberg registered-catalog-token-file requires registered-catalog-uri")
	}
	if c.Schema == "" && c.URI == "" && len(c.Namespace) == 0 && c.Warehouse == "" && c.DataRoot == "" && !c.AllowCreateTable {
		return nil
	}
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
	if c.DataRoot != "" || c.AllowCreateTable {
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
