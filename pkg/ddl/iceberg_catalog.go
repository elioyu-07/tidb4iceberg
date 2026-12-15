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

package ddl

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/icebergcatalog"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/sessionctx"
)

func setIcebergCatalogOptions(catalog *model.IcebergCatalogInfo, options []ast.IcebergTableOption) error {
	seen := make(map[string]struct{}, len(options))
	for _, option := range options {
		name := strings.ToLower(option.Name)
		if _, exists := seen[name]; exists {
			return fmt.Errorf("duplicate Iceberg Catalog option %q", option.Name)
		}
		seen[name] = struct{}{}
		switch name {
		case "uri":
			catalog.URI = option.Value
		case "warehouse":
			catalog.Warehouse = option.Value
		case "data_root":
			catalog.DataRoot = option.Value
		case "auth_profile":
			if option.Value != "" && !config.ValidIcebergIdentifier(option.Value) {
				return fmt.Errorf("invalid Iceberg Catalog auth profile name")
			}
			catalog.AuthProfile = option.Value
		default:
			return fmt.Errorf("unknown Iceberg Catalog option %q", option.Name)
		}
	}
	return nil
}

// ChangeIcebergCatalog validates the candidate on the issuing TiDB node and
// submits a metadata-only DDL job. The owner never performs remote requests.
func (e *executor) ChangeIcebergCatalog(ctx context.Context, sctx sessionctx.Context, stmt *ast.IcebergCatalogStmt) error {
	if !config.ValidIcebergIdentifier(stmt.Name.O) {
		return fmt.Errorf("invalid Iceberg Catalog name")
	}
	is := e.infoCache.GetLatest()
	catalogs := is.IcebergCatalogs()
	current := findIcebergCatalog(catalogs, stmt.Name.L)
	info := &model.IcebergCatalogInfo{Name: stmt.Name}
	if current != nil {
		copy := *current
		copy.Mappings = slices.Clone(current.Mappings)
		info = &copy
	}

	checkConnection := false
	switch stmt.Action {
	case ast.CreateIcebergCatalog:
		if current != nil {
			return fmt.Errorf("Iceberg Catalog %q already exists", stmt.Name.O)
		}
		for name := range config.GetGlobalConfig().Iceberg.Catalogs {
			if strings.EqualFold(name, stmt.Name.O) {
				return fmt.Errorf("Iceberg Catalog %q is already configured", stmt.Name.O)
			}
		}
		if err := setIcebergCatalogOptions(info, stmt.Options); err != nil {
			return err
		}
		checkConnection = true

	case ast.AlterIcebergCatalog, ast.AddIcebergMapping, ast.DropIcebergMapping, ast.DropIcebergCatalog:
		if current == nil {
			return fmt.Errorf("Iceberg Catalog %q does not exist", stmt.Name.O)
		}
		switch stmt.Action {
		case ast.AlterIcebergCatalog:
			if err := setIcebergCatalogOptions(info, stmt.Options); err != nil {
				return err
			}
			if info.URI != current.URI || info.Warehouse != current.Warehouse || info.DataRoot != current.DataRoot {
				// Changing the data source creates a new privilege identity for each binding.
				for i := range info.Mappings {
					info.Mappings[i].ID = 0
				}
			}
			checkConnection = true
		case ast.AddIcebergMapping:
			if !config.ValidIcebergIdentifier(stmt.Alias.O) || len(stmt.Namespace) == 0 {
				return fmt.Errorf("invalid Iceberg database name or namespace")
			}
			if is.SchemaExists(stmt.Alias) || config.GetGlobalConfig().Iceberg.Matches(stmt.Alias.L) ||
				hasIcebergMapping(catalogs, stmt.Alias.L) {
				return infoschema.ErrDatabaseExists.GenWithStackByArgs(stmt.Alias.O)
			}
			info.Mappings = append(info.Mappings, model.IcebergNamespace{
				Schema: stmt.Alias, Namespace: slices.Clone(stmt.Namespace),
			})
			checkConnection = true
		case ast.DropIcebergMapping:
			index := slices.IndexFunc(info.Mappings, func(mapping model.IcebergNamespace) bool {
				return mapping.Schema.L == stmt.Alias.L
			})
			if index < 0 {
				return fmt.Errorf("Iceberg database %q is not mapped by Catalog %q", stmt.Alias.O, stmt.Name.O)
			}
			info.Mappings = slices.Delete(info.Mappings, index, index+1)
		}
	default:
		return fmt.Errorf("unsupported Iceberg Catalog change")
	}
	if checkConnection {
		if err := icebergcatalog.ValidateManagedCatalog(ctx, info); err != nil {
			return err
		}
	}

	// Use a key outside the SQL database name space for the connection itself.
	// Mapped names also conflict with ordinary schema DDL on the same name.
	involving := []model.InvolvingSchemaInfo{{
		Database: icebergCatalogDDLKey(info.Name.L), Table: model.InvolvingAll,
	}}
	aliases := make(map[string]struct{})
	if current != nil {
		for _, mapping := range current.Mappings {
			aliases[mapping.Schema.L] = struct{}{}
		}
	}
	for _, mapping := range info.Mappings {
		aliases[mapping.Schema.L] = struct{}{}
	}
	for alias := range aliases {
		involving = append(involving, model.InvolvingSchemaInfo{Database: alias, Table: model.InvolvingAll})
	}
	job := &model.Job{
		Version:             model.GetJobVerInUse(),
		Type:                model.ActionIcebergCatalog,
		SchemaName:          info.Name.L,
		InvolvingSchemaInfo: involving,
		BinlogInfo:          &model.HistoryInfo{},
	}
	return e.doDDLJob2(sctx, job, &model.IcebergCatalogArgs{
		Catalog: info, PreviousVersion: info.Version, Drop: stmt.Action == ast.DropIcebergCatalog,
	})
}

func icebergCatalogDDLKey(name string) string {
	return "\x00iceberg-catalog:" + name
}

func findIcebergCatalog(catalogs []*model.IcebergCatalogInfo, name string) *model.IcebergCatalogInfo {
	for _, catalog := range catalogs {
		if catalog.Name.L == name {
			return catalog
		}
	}
	return nil
}

func hasIcebergMapping(catalogs []*model.IcebergCatalogInfo, name string) bool {
	for _, catalog := range catalogs {
		if slices.ContainsFunc(catalog.Mappings, func(mapping model.IcebergNamespace) bool {
			return mapping.Schema.L == name
		}) {
			return true
		}
	}
	return false
}

func onIcebergCatalog(jobCtx *jobContext, job *model.Job) (int64, error) {
	args, err := model.GetIcebergCatalogArgs(job)
	if err != nil {
		job.State = model.JobStateCancelled
		return 0, err
	}
	if args.Catalog == nil {
		job.State = model.JobStateCancelled
		return 0, fmt.Errorf("missing Iceberg Catalog metadata")
	}
	info := *args.Catalog
	info.Mappings = slices.Clone(info.Mappings)
	catalogs, err := jobCtx.metaMut.ListIcebergCatalogs()
	if err != nil {
		return 0, err
	}
	current := findIcebergCatalog(catalogs, info.Name.L)
	var currentVersion int64
	if current != nil {
		currentVersion = current.Version
	}
	if args.PreviousVersion != currentVersion {
		job.State = model.JobStateCancelled
		return 0, fmt.Errorf("Iceberg Catalog %q changed concurrently; retry the operation", info.Name.O)
	}
	if !args.Drop {
		otherCatalogs := slices.DeleteFunc(catalogs, func(catalog *model.IcebergCatalogInfo) bool {
			return catalog.Name.L == info.Name.L
		})
		is := jobCtx.infoCache.GetLatest()
		for _, mapping := range info.Mappings {
			if is.SchemaExists(mapping.Schema) || config.GetGlobalConfig().Iceberg.Matches(mapping.Schema.L) ||
				hasIcebergMapping(otherCatalogs, mapping.Schema.L) {
				job.State = model.JobStateCancelled
				return 0, infoschema.ErrDatabaseExists.GenWithStackByArgs(mapping.Schema.O)
			}
		}
	}
	version, err := updateSchemaVersion(jobCtx, job)
	if err != nil {
		return 0, err
	}
	state := model.StatePublic
	if args.Drop {
		state = model.StateNone
		err = jobCtx.metaMut.DropIcebergCatalog(info.Name.L)
	} else {
		info.Version = version
		info.SourceID = version
		if current != nil && current.URI == info.URI && current.Warehouse == info.Warehouse && current.DataRoot == info.DataRoot {
			info.SourceID = current.SourceIdentity()
		}
		for i := range info.Mappings {
			if info.Mappings[i].ID == 0 {
				info.Mappings[i].ID = version
			}
		}
		err = jobCtx.metaMut.PutIcebergCatalog(&info)
	}
	if err != nil {
		return 0, err
	}
	job.FinishDBJob(model.JobStateDone, state, version, nil)
	return version, nil
}
