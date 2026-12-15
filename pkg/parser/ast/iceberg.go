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

package ast

import (
	"github.com/pingcap/tidb/pkg/parser/format"
	"github.com/pingcap/tidb/pkg/parser/model"
)

// IcebergCatalogAction selects the catalog or namespace change.
type IcebergCatalogAction byte

const (
	CreateIcebergCatalog IcebergCatalogAction = iota
	AlterIcebergCatalog
	AddIcebergMapping
	DropIcebergMapping
	DropIcebergCatalog
)

// IcebergCatalogStmt manages SQL-configured REST catalogs.
type IcebergCatalogStmt struct {
	ddlNode
	Action    IcebergCatalogAction
	Name      model.CIStr
	Options   []IcebergTableOption
	Alias     model.CIStr
	Namespace []string
}

// Restore implements Node.
func (n *IcebergCatalogStmt) Restore(ctx *format.RestoreCtx) error {
	switch n.Action {
	case CreateIcebergCatalog:
		ctx.WriteKeyWord("CREATE CATALOG ")
	case DropIcebergCatalog:
		ctx.WriteKeyWord("DROP CATALOG ")
	default:
		ctx.WriteKeyWord("ALTER CATALOG ")
	}
	ctx.WriteName(n.Name.O)
	switch n.Action {
	case CreateIcebergCatalog, AlterIcebergCatalog:
		if n.Action == CreateIcebergCatalog {
			ctx.WriteKeyWord(" USING ICEBERG")
		} else {
			ctx.WriteKeyWord(" SET")
		}
		ctx.WriteKeyWord(" OPTIONS")
		ctx.WritePlain(" (")
		for i, option := range n.Options {
			if i != 0 {
				ctx.WritePlain(", ")
			}
			ctx.WriteName(option.Name)
			ctx.WritePlain(" = ")
			ctx.WriteString(option.Value)
		}
		ctx.WritePlain(")")
	case AddIcebergMapping:
		ctx.WriteKeyWord(" ADD MAPPING ")
		ctx.WriteName(n.Alias.O)
		ctx.WriteKeyWord(" TO NAMESPACE")
		ctx.WritePlain(" (")
		for i, part := range n.Namespace {
			if i != 0 {
				ctx.WritePlain(", ")
			}
			ctx.WriteString(part)
		}
		ctx.WritePlain(")")
	case DropIcebergMapping:
		ctx.WriteKeyWord(" DROP MAPPING ")
		ctx.WriteName(n.Alias.O)
	}
	return nil
}

// Accept implements Node.
func (n *IcebergCatalogStmt) Accept(v Visitor) (Node, bool) {
	node, _ := v.Enter(n)
	return v.Leave(node)
}
