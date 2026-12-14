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
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/apache/iceberg-go/table"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/privilege"
)

// Register reads the source definition and builds the TiDB metadata for a local alias.
func Register(ctx context.Context, stmt *ast.CreateTableStmt) (*model.TableInfo, error) {
	values := make(map[string]string, len(stmt.IcebergOptions))
	for _, option := range stmt.IcebergOptions {
		name := strings.ToLower(option.Name)
		switch name {
		case "catalog_uri", "namespace", "table_name", "data_root", "warehouse":
		default:
			return nil, fmt.Errorf("unknown Iceberg table option %q", option.Name)
		}
		if _, exists := values[name]; exists {
			return nil, fmt.Errorf("duplicate Iceberg table option %q", option.Name)
		}
		values[name] = option.Value
	}
	for _, name := range []string{"catalog_uri", "namespace", "table_name", "data_root"} {
		if values[name] == "" {
			return nil, fmt.Errorf("Iceberg table option %s is required", name)
		}
	}
	source := &model.IcebergTableInfo{
		CatalogURI: values["catalog_uri"], Namespace: values["namespace"], TableName: values["table_name"],
		DataRoot: values["data_root"], Warehouse: values["warehouse"],
	}
	if !config.ValidIcebergIdentifier(source.TableName) {
		return nil, errors.New("invalid Iceberg source table name")
	}

	tbl, _, err := LoadRegistered(ctx, stmt.Table.Schema.O, source)
	if err != nil {
		return nil, err
	}
	info, err := TableInfo(tbl)
	if err != nil {
		return nil, err
	}
	source.UUID = tbl.Metadata().TableUUID().String()
	info.Iceberg = source
	info.Name = stmt.Table.Name
	info.Version = model.CurrLatestTableInfoVersion
	return info, nil
}

// LoadRegistered resolves an exact source and verifies the stored table identity.
func LoadRegistered(ctx context.Context, schema string, source *model.IcebergTableInfo) (*table.Table, config.IcebergCatalog, error) {
	cfg := config.IcebergCatalog{
		Schema: schema, URI: source.CatalogURI, Namespace: strings.Split(source.Namespace, "."),
		DataRoot: source.DataRoot, Warehouse: source.Warehouse,
	}
	if err := cfg.Valid(); err != nil {
		return nil, cfg, err
	}
	root, err := cfg.DataRootURL()
	if err != nil {
		return nil, cfg, err
	}
	token, err := registeredCatalogToken(cfg.URI)
	if err != nil {
		return nil, cfg, err
	}
	ctx, catalog, closeCatalog, err := openCatalog(ctx, cfg, false, token)
	if err != nil {
		return nil, cfg, err
	}
	defer closeCatalog()
	tbl, err := catalog.Load(ctx, pmodel.NewCIStr(source.TableName))
	if err != nil {
		return nil, cfg, err
	}
	if source.UUID != "" && tbl.Metadata().TableUUID().String() != source.UUID {
		return nil, cfg, errors.New("Iceberg source table UUID changed")
	}
	if _, err := locationInDataRoot(root, tbl.MetadataLocation()); err != nil {
		return nil, cfg, err
	}
	return tbl, cfg, nil
}

func registeredCatalogToken(uri string) (string, error) {
	cfg := config.GetGlobalConfig().Iceberg
	// Bind the credential to the operator-configured Catalog base URI.
	if cfg.RegisteredCatalogURI == "" || strings.TrimSuffix(uri, "/") != strings.TrimSuffix(cfg.RegisteredCatalogURI, "/") {
		return "", nil
	}
	if cfg.RegisteredCatalogTokenFile == "" {
		token := os.Getenv("TIDB_ICEBERG_REGISTERED_CATALOG_TOKEN")
		if token == "" {
			return "", errors.New("Iceberg registered Catalog requires a token file or TIDB_ICEBERG_REGISTERED_CATALOG_TOKEN")
		}
		return token, nil
	}

	return readCatalogTokenFile(cfg.RegisteredCatalogTokenFile, "Iceberg registered Catalog")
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

// RegisteredPrivilegeKey scopes SELECT to the lifetime of a TiDB registration.
func RegisteredPrivilegeKey(tableID int64) string {
	return privilege.IcebergTableGrantPrefix + strconv.FormatInt(tableID, 10)
}

// RegistrationOptions reconstructs the non-secret SQL arguments of a registration.
func RegistrationOptions(source *model.IcebergTableInfo) []ast.IcebergTableOption {
	options := []ast.IcebergTableOption{
		{Name: "catalog_uri", Value: source.CatalogURI},
		{Name: "namespace", Value: source.Namespace},
		{Name: "table_name", Value: source.TableName},
		{Name: "data_root", Value: source.DataRoot},
	}
	if source.Warehouse != "" {
		options = append(options, ast.IcebergTableOption{Name: "warehouse", Value: source.Warehouse})
	}
	return options
}
