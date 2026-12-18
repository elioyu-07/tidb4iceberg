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
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

// IcebergCatalog configures Iceberg reads and deployment-managed authentication.
// Connection and namespace fields are resolved from SQL Catalog metadata.
type IcebergCatalog struct {
	AdaptivePrefetch bool                                 `toml:"adaptive-prefetch" json:"adaptive-prefetch"`
	ReadConcurrency  int                                  `toml:"read-concurrency" json:"read-concurrency"`
	FooterCache      bool                                 `toml:"footer-cache" json:"footer-cache"`
	StorageProfiles  map[string]IcebergStorageProfile     `toml:"storage-profiles" json:"storage-profiles"`
	AuthProfiles     map[string]IcebergCatalogAuthProfile `toml:"auth-profiles" json:"auth-profiles"`

	URI            string   `toml:"-" json:"-"`
	Warehouse      string   `toml:"-" json:"-"`
	DataRoot       string   `toml:"-" json:"-"`
	Namespace      []string `toml:"-" json:"-"`
	CatalogName    string   `toml:"-" json:"-"`
	SourceID       int64    `toml:"-" json:"-"`
	AuthProfile    string   `toml:"-" json:"-"`
	StorageProfile string   `toml:"-" json:"-"`
	PrivilegeDB    string   `toml:"-" json:"-"`
}

// IcebergCatalogAuthProfile binds a deployment-managed identity to an exact
// REST URL or an ordered set of Hive Metastore endpoints.
type IcebergCatalogAuthProfile struct {
	URI                    string `toml:"uri" json:"uri"`
	TokenFile              string `toml:"token-file" json:"token-file"`
	OAuth2TokenURL         string `toml:"oauth2-token-url" json:"oauth2-token-url"`
	OAuth2ClientID         string `toml:"oauth2-client-id" json:"oauth2-client-id"`
	OAuth2ClientSecretFile string `toml:"oauth2-client-secret-file" json:"oauth2-client-secret-file"`
	OAuth2Scope            string `toml:"oauth2-scope" json:"oauth2-scope"`
	KerberosPrincipal      string `toml:"kerberos-principal" json:"kerberos-principal"`
	KerberosKeytab         string `toml:"kerberos-keytab" json:"kerberos-keytab"`
	KerberosConfig         string `toml:"kerberos-config" json:"kerberos-config"`
	KerberosService        string `toml:"kerberos-service" json:"kerberos-service"`
}

// IcebergStorageProfile lets one SQL Catalog use a narrowly scoped S3 role.
// TiDB's process identity assumes the role; SQL only persists the profile name.
type IcebergStorageProfile struct {
	Catalog        string `toml:"catalog" json:"catalog"`
	DataRoot       string `toml:"data-root" json:"data-root"`
	Region         string `toml:"region" json:"region"`
	RoleARN        string `toml:"role-arn" json:"role-arn"`
	ExternalIDFile string `toml:"external-id-file" json:"external-id-file"`
}

// ManagedCatalogAuth resolves a local profile only for its configured endpoint(s).
func (c IcebergCatalog) ManagedCatalogAuth(name, uri string) (IcebergCatalogAuthProfile, error) {
	profile, ok := c.AuthProfiles[name]
	if !ok {
		return profile, fmt.Errorf("unknown Iceberg Catalog auth profile %q", name)
	}
	if err := profile.valid(); err != nil {
		return IcebergCatalogAuthProfile{}, err
	}
	if (IcebergCatalog{URI: uri}).IsHiveMetastore() && profile.KerberosPrincipal != "" {
		configured, configErr := IcebergHMSEndpoints(profile.URI)
		requested, requestErr := IcebergHMSEndpoints(uri)
		if configErr == nil && requestErr == nil && slices.Equal(configured, requested) {
			return profile, nil
		}
	} else if sameIcebergHTTPSURL(profile.URI, uri) {
		return profile, nil
	}
	return IcebergCatalogAuthProfile{}, fmt.Errorf("Iceberg Catalog URI does not match its auth profile")
}

// ManagedCatalogTokenFile resolves a SQL catalog's authorized token file.
func (c IcebergCatalog) ManagedCatalogTokenFile(name, uri string) (string, error) {
	profile, err := c.ManagedCatalogAuth(name, uri)
	if err == nil && profile.TokenFile == "" {
		err = fmt.Errorf("Iceberg Catalog auth profile does not use a token file")
	}
	return profile.TokenFile, err
}

// ManagedCatalogStorage binds a profile to both the Catalog name and its
// canonical S3 data root, preventing SQL from reusing the role elsewhere.
func (c IcebergCatalog) ManagedCatalogStorage(cfg IcebergCatalog) (IcebergStorageProfile, error) {
	profile, exists := c.StorageProfiles[cfg.StorageProfile]
	if !exists {
		return profile, fmt.Errorf("unknown Iceberg storage profile %q", cfg.StorageProfile)
	}
	if err := profile.valid(); err != nil {
		return IcebergStorageProfile{}, err
	}
	configured, _ := (IcebergCatalog{DataRoot: profile.DataRoot}).DataRootURL()
	requested, err := cfg.DataRootURL()
	if err != nil || !strings.EqualFold(cfg.CatalogName, profile.Catalog) ||
		configured.Scheme != requested.Scheme || configured.Host != requested.Host ||
		configured.EscapedPath() != requested.EscapedPath() {
		return IcebergStorageProfile{}, fmt.Errorf("Iceberg Catalog name or S3 data-root does not match its storage profile")
	}
	return profile, nil
}

func sameIcebergHTTPSURL(a, b string) bool {
	u, uErr := parseIcebergCatalogURI(a)
	v, vErr := parseIcebergCatalogURI(b)
	return uErr == nil && vErr == nil && u.Scheme == "https" && v.Scheme == "https" &&
		strings.EqualFold(u.Host, v.Host) && strings.TrimSuffix(u.EscapedPath(), "/") == strings.TrimSuffix(v.EscapedPath(), "/")
}

func (p IcebergCatalogAuthProfile) valid() error {
	oauth := p.OAuth2TokenURL != "" || p.OAuth2ClientID != "" || p.OAuth2ClientSecretFile != "" || p.OAuth2Scope != ""
	kerberos := p.KerberosPrincipal != "" || p.KerberosKeytab != "" || p.KerberosConfig != "" || p.KerberosService != ""
	if kerberos && !oauth && p.TokenFile == "" {
		client, realm, ok := strings.Cut(p.KerberosPrincipal, "@")
		if _, err := IcebergHMSEndpoints(p.URI); err != nil || !ok || client == "" || realm == "" ||
			strings.ContainsAny(realm, "@/ \t\r\n") || !path.IsAbs(p.KerberosKeytab) || !path.IsAbs(p.KerberosConfig) ||
			strings.ContainsAny(p.KerberosService, "@/ \t\r\n") {
			return fmt.Errorf("Kerberos requires Hive Metastore URI(s), a principal with realm, and absolute keytab/config paths")
		}
		return nil
	}
	if kerberos || !sameIcebergHTTPSURL(p.URI, p.URI) || oauth == (p.TokenFile != "") {
		return fmt.Errorf("REST requires HTTPS and exactly one token file or OAuth2 client-credentials configuration")
	}
	if oauth && (!sameIcebergHTTPSURL(p.OAuth2TokenURL, p.OAuth2TokenURL) ||
		p.OAuth2ClientID == "" || !path.IsAbs(p.OAuth2ClientSecretFile)) {
		return fmt.Errorf("OAuth2 requires an HTTPS token URL, client ID, and absolute client-secret-file path")
	}
	return nil
}

func (p IcebergStorageProfile) valid() error {
	root, err := (IcebergCatalog{DataRoot: p.DataRoot}).DataRootURL()
	parts := strings.SplitN(p.RoleARN, ":", 6)
	if err != nil || root.Scheme != "s3" || !ValidIcebergIdentifier(p.Catalog) || p.Region == "" ||
		len(parts) != 6 || parts[0] != "arn" || !strings.HasPrefix(parts[1], "aws") ||
		parts[2] != "iam" || parts[3] != "" || len(parts[4]) != 12 ||
		strings.Trim(parts[4], "0123456789") != "" || !strings.HasPrefix(parts[5], "role/") ||
		len(parts[5]) <= len("role/") || strings.ContainsAny(parts[5], " \t\r\n") ||
		(p.ExternalIDFile != "" && !path.IsAbs(p.ExternalIDFile)) {
		return fmt.Errorf("storage profile requires a Catalog name, S3 data-root, AWS region and IAM role ARN")
	}
	return nil
}

// IcebergHMSEndpoints normalizes an ordered list of trusted Thrift addresses.
func IcebergHMSEndpoints(uri string) ([]string, error) {
	raw := strings.Split(uri, ",")
	if len(raw) > 8 {
		return nil, fmt.Errorf("Iceberg Hive Metastore accepts at most eight endpoints")
	}
	endpoints := make([]string, 0, len(raw))
	for _, v := range raw {
		u, err := parseIcebergCatalogURI(strings.TrimSpace(v))
		if err != nil || u.Scheme != "thrift" || (u.Path != "" && u.Path != "/") {
			return nil, fmt.Errorf("Iceberg Hive Metastore URI must contain only the host and optional port")
		}
		port := u.Port()
		if port == "" {
			port = "9083"
		}
		n, err := strconv.Atoi(port)
		if err != nil || n < 1 || n > 65535 {
			return nil, fmt.Errorf("invalid Iceberg Hive Metastore port")
		}
		address := net.JoinHostPort(strings.ToLower(u.Hostname()), strconv.Itoa(n))
		if slices.Contains(endpoints, address) {
			return nil, fmt.Errorf("duplicate Iceberg Hive Metastore endpoint")
		}
		endpoints = append(endpoints, address)
	}
	return endpoints, nil
}

// IsHiveMetastore reports whether the connection uses the Thrift metastore API.
func (c IcebergCatalog) IsHiveMetastore() bool {
	scheme, _, _ := strings.Cut(strings.TrimSpace(c.URI), ":")
	return strings.EqualFold(scheme, "thrift")
}

// ValidateManagedCatalog checks the options accepted by SQL Catalog DDL.
func (c IcebergCatalog) ValidateManagedCatalog() error {
	if c.IsHiveMetastore() {
		if _, err := IcebergHMSEndpoints(c.URI); err != nil {
			return err
		}
		if c.Warehouse != "" {
			return fmt.Errorf("WAREHOUSE is available only for HTTPS REST Catalogs")
		}
	} else if u, err := parseIcebergCatalogURI(c.URI); err != nil || u.Scheme != "https" || strings.Contains(c.URI, ",") {
		return fmt.Errorf("SQL Iceberg Catalogs require a valid HTTPS REST URI or thrift:// Hive Metastore URI")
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
		if !ValidIcebergIdentifier(name) {
			return fmt.Errorf("invalid Iceberg auth profile name")
		}
		if err := profile.valid(); err != nil {
			return fmt.Errorf("Iceberg Catalog auth profile %q: %w", name, err)
		}
	}
	for name, profile := range c.StorageProfiles {
		if !ValidIcebergIdentifier(name) {
			return fmt.Errorf("invalid Iceberg storage profile name")
		}
		if err := profile.valid(); err != nil {
			return fmt.Errorf("Iceberg storage profile %q: %w", name, err)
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
