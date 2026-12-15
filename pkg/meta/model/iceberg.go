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

package model

import pmodel "github.com/pingcap/tidb/pkg/parser/model"

// IcebergCatalogInfo is a SQL-managed REST connection. Credentials are provided
// by the local authentication profile and are never stored here.
type IcebergCatalogInfo struct {
	Name        pmodel.CIStr       `json:"name"`
	URI         string             `json:"uri"`
	Warehouse   string             `json:"warehouse,omitempty"`
	DataRoot    string             `json:"data_root"`
	AuthProfile string             `json:"auth_profile,omitempty"`
	Version     int64              `json:"version"`
	SourceID    int64              `json:"source_id,omitempty"`
	Mappings    []IcebergNamespace `json:"mappings,omitempty"`
}

// SourceIdentity identifies the source across changes to credentials and mappings.
func (c *IcebergCatalogInfo) SourceIdentity() int64 {
	if c.SourceID != 0 {
		return c.SourceID
	}
	return c.Version
}

// IcebergNamespace exposes one remote namespace under a MySQL database name.
type IcebergNamespace struct {
	Schema    pmodel.CIStr `json:"schema"`
	Namespace []string     `json:"namespace"`
	// ID identifies the binding for privileges, even when a SQL name is reused.
	ID int64 `json:"id"`
}

// IcebergCatalogArgs publishes a complete catalog revision atomically.
type IcebergCatalogArgs struct {
	Catalog         *IcebergCatalogInfo `json:"catalog"`
	PreviousVersion int64               `json:"previous_version"`
	Drop            bool                `json:"drop"`
}

func (a *IcebergCatalogArgs) getArgsV1(*Job) []any    { return []any{a} }
func (a *IcebergCatalogArgs) decodeV1(job *Job) error { return job.decodeArgs(a) }

// GetIcebergCatalogArgs reads the proposed revision from the DDL job.
func GetIcebergCatalogArgs(job *Job) (*IcebergCatalogArgs, error) {
	return getOrDecodeArgs[*IcebergCatalogArgs](&IcebergCatalogArgs{}, job)
}
