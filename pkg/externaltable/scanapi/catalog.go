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

package scanapi

import (
	"context"
	"strings"

	"github.com/pingcap/tidb/pkg/parser/model"
)

// ReadName keeps the SQL spelling so each provider can implement its namespace
// and table rules without changing the parser.
type ReadName struct {
	Namespace, Table model.CIStr
}

// Binding separates a version-pinned read from its persisted authorization
// identity. On failure, a catalog may return only the grant database, so the
// caller can check whether the user is allowed to see the lookup error.
type Binding struct {
	Read                      BoundTable
	PrivilegeDB, PrivilegeKey string
}

// ReadCatalog is a read-only binding extension. The assigned SQL catalog name
// scopes the key; Key must canonicalize aliases before any metadata I/O.
type ReadCatalog interface {
	Key(ReadName) string
	BindCurrent(context.Context, ReadName) (Binding, error)
}

type readCatalogKey string

// WithReadCatalog supplies a trusted host catalog for the SQL calls using ctx.
// This is not SQL catalog DDL and cannot be installed by SQL users.
func WithReadCatalog(ctx context.Context, name string, catalog ReadCatalog) context.Context {
	return context.WithValue(ctx, readCatalogKey(strings.ToLower(name)), catalog)
}

// CatalogForRead finds the context-scoped catalog without any registry or I/O.
func CatalogForRead(ctx context.Context, name model.CIStr) ReadCatalog {
	catalog, _ := ctx.Value(readCatalogKey(name.L)).(ReadCatalog)
	return catalog
}
