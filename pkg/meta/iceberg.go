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

package meta

import (
	"encoding/json"

	"github.com/pingcap/tidb/pkg/meta/model"
)

var icebergCatalogKey = []byte("IcebergCatalogs")

// ListIcebergCatalogs loads the registry at the reader's schema snapshot.
func (m *Mutator) ListIcebergCatalogs() ([]*model.IcebergCatalogInfo, error) {
	pairs, err := m.txn.HGetAll(icebergCatalogKey)
	if err != nil {
		return nil, err
	}
	catalogs := make([]*model.IcebergCatalogInfo, 0, len(pairs))
	for _, pair := range pairs {
		info := &model.IcebergCatalogInfo{}
		if err := json.Unmarshal(pair.Value, info); err != nil {
			return nil, err
		}
		catalogs = append(catalogs, info)
	}
	return catalogs, nil
}

// GetIcebergCatalog loads a named catalog in the current metadata transaction.
func (m *Mutator) GetIcebergCatalog(name string) (*model.IcebergCatalogInfo, error) {
	data, err := m.txn.HGet(icebergCatalogKey, []byte(name))
	if err != nil || len(data) == 0 {
		return nil, err
	}
	catalog := &model.IcebergCatalogInfo{}
	if err := json.Unmarshal(data, catalog); err != nil {
		return nil, err
	}
	return catalog, nil
}

// PutIcebergCatalog writes a validated catalog revision.
func (m *Mutator) PutIcebergCatalog(catalog *model.IcebergCatalogInfo) error {
	data, err := json.Marshal(catalog)
	if err != nil {
		return err
	}
	return m.txn.HSet(icebergCatalogKey, []byte(catalog.Name.L), data)
}

// DropIcebergCatalog removes only the TiDB registration.
func (m *Mutator) DropIcebergCatalog(name string) error {
	return m.txn.HDel(icebergCatalogKey, []byte(name))
}
