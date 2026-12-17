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
	"strings"

	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/icebergcatalog"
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
		case "storage_profile":
			if option.Value != "" && !config.ValidIcebergIdentifier(option.Value) {
				return fmt.Errorf("invalid Iceberg storage profile name")
			}
			catalog.StorageProfile = option.Value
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
		catalogCopy := *current
		info = &catalogCopy
	}

	checkConnection := false
	switch stmt.Action {
	case ast.CreateIcebergCatalog:
		if current != nil {
			return fmt.Errorf("Iceberg Catalog %q already exists", stmt.Name.O)
		}
		if err := setIcebergCatalogOptions(info, stmt.Options); err != nil {
			return err
		}
		checkConnection = true

	case ast.AlterIcebergCatalog:
		if current == nil {
			return fmt.Errorf("Iceberg Catalog %q does not exist", stmt.Name.O)
		}
		if err := setIcebergCatalogOptions(info, stmt.Options); err != nil {
			return err
		}
		checkConnection = true
	case ast.DropIcebergCatalog:
		if current == nil {
			return fmt.Errorf("Iceberg Catalog %q does not exist", stmt.Name.O)
		}
	default:
		return fmt.Errorf("unsupported Iceberg Catalog change")
	}
	if checkConnection {
		if err := icebergcatalog.ValidateManagedCatalog(ctx, info); err != nil {
			return err
		}
	}

	// Use a key outside the SQL database name space for the connection.
	involving := []model.InvolvingSchemaInfo{{
		Database: icebergCatalogDDLKey(info.Name.L), Table: model.InvolvingAll,
	}}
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
		if current != nil && current.SourceID > 0 && current.URI == info.URI && current.Warehouse == info.Warehouse && current.DataRoot == info.DataRoot && current.StorageProfile == info.StorageProfile {
			info.SourceID = current.SourceID
		}
		err = jobCtx.metaMut.PutIcebergCatalog(&info)
	}
	if err != nil {
		return 0, err
	}
	job.FinishDBJob(model.JobStateDone, state, version, nil)
	return version, nil
}
