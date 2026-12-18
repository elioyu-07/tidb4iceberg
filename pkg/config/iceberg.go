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
	"net/url"
	"path"
	"strings"
	"unicode/utf8"
)

// IcebergCatalog configures Iceberg reads and deployment-managed authentication.
// Connection and namespace fields are resolved from SQL Catalog metadata.
type IcebergCatalog struct {
	AdaptivePrefetch bool                                 `toml:"adaptive-prefetch" json:"adaptive-prefetch"`
	ReadConcurrency  int                                  `toml:"read-concurrency" json:"read-concurrency"`
	FooterCache      bool                                 `toml:"footer-cache" json:"footer-cache"`
	AuthProfiles     map[string]IcebergCatalogAuthProfile `toml:"auth-profiles" json:"auth-profiles"`

	URI         string   `toml:"-" json:"-"`
	Warehouse   string   `toml:"-" json:"-"`
	DataRoot    string   `toml:"-" json:"-"`
	Namespace   []string `toml:"-" json:"-"`
	CatalogName string   `toml:"-" json:"-"`
	AuthProfile string   `toml:"-" json:"-"`
	PrivilegeDB string   `toml:"-" json:"-"`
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

// IsHiveMetastore reports whether the connection uses the Thrift metastore API.
func (c IcebergCatalog) IsHiveMetastore() bool {
	scheme, _, _ := strings.Cut(c.URI, ":")
	return strings.EqualFold(scheme, "thrift")
}

// ValidateManagedCatalog checks the options accepted by SQL Catalog DDL.
func (c IcebergCatalog) ValidateManagedCatalog() error {
	u, err := parseIcebergCatalogURI(c.URI)
	if err != nil || (u.Scheme != "https" && u.Scheme != "thrift") {
		return fmt.Errorf("SQL Iceberg Catalogs require a valid HTTPS REST URI or thrift:// Hive Metastore URI")
	}
	if u.Scheme == "thrift" {
		if u.Path != "" && u.Path != "/" {
			return fmt.Errorf("Iceberg Hive Metastore URI must contain only the host and optional port")
		}
		if c.AuthProfile != "" || c.Warehouse != "" {
			return fmt.Errorf("AUTH_PROFILE and WAREHOUSE are available only for HTTPS REST Catalogs")
		}
	}
	root, err := c.DataRootURL()
	if err != nil || root.Scheme != "s3" {
		return fmt.Errorf("SQL Iceberg Catalogs require a valid s3:// data-root")
	}
	return nil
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
	for name, profile := range c.AuthProfiles {
		u, err := parseIcebergCatalogURI(profile.URI)
		if !ValidIcebergIdentifier(name) || err != nil || u.Scheme != "https" || profile.TokenFile == "" {
			return fmt.Errorf("Iceberg Catalog auth profile %q requires an HTTPS REST URI and token file", name)
		}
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
		!strings.ContainsAny(name, "/\\\x00\x1f")
}
