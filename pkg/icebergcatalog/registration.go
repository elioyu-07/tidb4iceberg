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
	"strconv"
	"strings"

	"github.com/apache/iceberg-go/table"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/privilege"
)

// Register reads the source definition and builds the TiDB metadata for a local alias.
func Register(ctx context.Context, is infoschema.InfoSchema, stmt *ast.CreateTableStmt) (*model.TableInfo, error) {
	values := make(map[string]string, len(stmt.IcebergOptions))
	for _, option := range stmt.IcebergOptions {
		name := strings.ToLower(option.Name)
		switch name {
		case "catalog_name", "namespace", "table_name":
		default:
			return nil, fmt.Errorf("unknown Iceberg table option %q", option.Name)
		}
		if _, exists := values[name]; exists {
			return nil, fmt.Errorf("duplicate Iceberg table option %q", option.Name)
		}
		values[name] = option.Value
	}
	for _, name := range []string{"catalog_name", "namespace", "table_name"} {
		if values[name] == "" {
			return nil, fmt.Errorf("Iceberg table option %s is required", name)
		}
	}
	if !config.ValidIcebergIdentifier(values["catalog_name"]) {
		return nil, errors.New("invalid Iceberg Catalog name")
	}
	if !config.ValidIcebergIdentifier(values["table_name"]) {
		return nil, errors.New("invalid Iceberg source table name")
	}
	catalogName := strings.ToLower(values["catalog_name"])
	catalog := lookupRegistrationCatalog(is, catalogName)
	if catalog == nil {
		return nil, fmt.Errorf("Iceberg Catalog %q does not exist", catalogName)
	}
	source := &model.IcebergTableInfo{
		CatalogName: catalogName,
		CatalogID:   catalog.SourceIdentity(),
		Namespace:   values["namespace"],
		TableName:   values["table_name"],
	}
	tbl, _, err := loadRegistrationSource(ctx, catalog, stmt.Table.Schema.O, source)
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

func lookupRegistrationCatalog(is infoschema.InfoSchema, name string) *model.IcebergCatalogInfo {
	for _, catalog := range is.IcebergCatalogs() {
		if catalog.Name.L == name {
			return catalog
		}
	}
	return nil
}

// LoadRegistered resolves a registration using the catalog in the current schema snapshot.
func LoadRegistered(ctx context.Context, is infoschema.InfoSchema, schema string, source *model.IcebergTableInfo) (*table.Table, config.IcebergCatalog, error) {
	if source.CatalogName == "" || source.CatalogID == 0 {
		return nil, config.IcebergCatalog{}, errors.New("Iceberg table must be registered again using catalog_name")
	}
	catalog := lookupRegistrationCatalog(is, source.CatalogName)
	if catalog == nil || catalog.SourceIdentity() != source.CatalogID {
		return nil, config.IcebergCatalog{}, fmt.Errorf("Iceberg Catalog %q was dropped or its source changed; register the table again", source.CatalogName)
	}
	return loadRegistrationSource(ctx, catalog, schema, source)
}

func loadRegistrationSource(ctx context.Context, catalog *model.IcebergCatalogInfo, schema string, source *model.IcebergTableInfo) (*table.Table, config.IcebergCatalog, error) {
	cfg := managedConfig(catalog, nil)
	cfg.Schema = schema
	cfg.Namespace = strings.Split(source.Namespace, ".")
	if err := cfg.Valid(); err != nil {
		return nil, cfg, err
	}
	ctx, connection, closeCatalog, err := Open(ctx, cfg)
	if err != nil {
		return nil, cfg, err
	}
	defer closeCatalog()
	tbl, err := connection.Load(ctx, pmodel.NewCIStr(source.TableName))
	if err != nil {
		return nil, cfg, err
	}
	if source.UUID != "" && tbl.Metadata().TableUUID().String() != source.UUID {
		return nil, cfg, errors.New("Iceberg source table UUID changed")
	}
	return tbl, cfg, nil
}

// RegisteredPrivilegeKey scopes SELECT to the lifetime of a TiDB registration.
func RegisteredPrivilegeKey(tableID int64) string {
	return privilege.IcebergTableGrantPrefix + strconv.FormatInt(tableID, 10)
}

// RegistrationOptions reconstructs the non-secret SQL arguments of a registration.
func RegistrationOptions(source *model.IcebergTableInfo) []ast.IcebergTableOption {
	return []ast.IcebergTableOption{
		{Name: "catalog_name", Value: source.CatalogName},
		{Name: "namespace", Value: source.Namespace},
		{Name: "table_name", Value: source.TableName},
	}
}
