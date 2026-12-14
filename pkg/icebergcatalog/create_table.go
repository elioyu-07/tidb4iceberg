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
	"slices"
	"strings"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/google/uuid"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
)

// CreateTable creates an empty unpartitioned Parquet table in the mapped Catalog namespace.
func CreateTable(ctx context.Context, cfg config.IcebergCatalog, stmt *ast.CreateTableStmt) error {
	if !cfg.AllowCreateTable {
		return ErrReadOnly
	}
	schema, err := createIcebergSchema(stmt)
	if err != nil {
		return err
	}
	root, err := cfg.DataRootURL()
	if err != nil {
		return err
	}
	ctx, c, closeCatalog, err := openCatalog(ctx, cfg, true, os.Getenv("TIDB_ICEBERG_CATALOG_TOKEN"))
	if err != nil {
		return err
	}
	defer closeCatalog()

	// TiDB resolves names case-insensitively. Canonicalize competing TiDB creates
	// and reject an existing differently cased Catalog name before submitting.
	name := stmt.Table.Name.L
	exists := infoschema.ErrTableExists.FastGenByArgs(ast.Ident{Schema: stmt.Table.Schema, Name: stmt.Table.Name})
	names, err := c.Names(ctx)
	if err != nil {
		return err
	}
	for _, existing := range names {
		if existing.L == name {
			return exists
		}
	}

	ident := append(slices.Clone(cfg.Namespace), name)
	props := iceberg.Properties{"format-version": "2", "write.format.default": "parquet"}
	tbl, err := c.rest.CreateTable(ctx, ident, schema, catalog.WithProperties(props))
	if errors.Is(err, catalog.ErrTableAlreadyExists) {
		return exists
	}
	if errors.Is(err, catalog.ErrNoSuchNamespace) {
		return infoschema.ErrDatabaseNotExists.GenWithStackByArgs(cfg.Schema)
	}
	if err != nil {
		return errors.New("Iceberg CREATE TABLE did not receive confirmation. To check the outcome, run SHOW TABLES before retrying")
	}
	if _, err := locationInDataRoot(root, strings.TrimRight(tbl.Location(), "/")); err != nil {
		return errors.New("the Catalog created the Iceberg table outside the configured data-root")
	}
	if _, err := locationInDataRoot(root, tbl.MetadataLocation()); err != nil {
		return errors.New("the Catalog created Iceberg metadata outside the configured data-root")
	}
	if tbl.Metadata().Version() != 2 || tbl.Metadata().TableUUID() == uuid.Nil {
		return errors.New("the Catalog created a table without the expected Iceberg v2 format and UUID")
	}
	_, err = TableInfo(tbl)
	return err
}

func createIcebergSchema(stmt *ast.CreateTableStmt) (*iceberg.Schema, error) {
	if stmt.TemporaryKeyword != ast.TemporaryNone || stmt.ReferTable != nil || stmt.Select != nil ||
		stmt.Partition != nil || len(stmt.Constraints) != 0 || len(stmt.Options) != 0 || len(stmt.Cols) == 0 {
		return nil, errors.New("Iceberg CREATE TABLE accepts plain column definitions only")
	}
	if !config.ValidIcebergIdentifier(stmt.Table.Name.O) {
		return nil, fmt.Errorf("invalid Iceberg table name %q", stmt.Table.Name.O)
	}
	fields := make([]iceberg.NestedField, 0, len(stmt.Cols))
	names := make(map[string]struct{}, len(stmt.Cols))
	for i, col := range stmt.Cols {
		name := col.Name.Name
		if _, exists := names[name.L]; exists {
			return nil, fmt.Errorf("duplicate Iceberg column %q", name.O)
		}
		if !config.ValidIcebergIdentifier(name.O) || name.O == "*" {
			return nil, fmt.Errorf("invalid Iceberg column name %q", name.O)
		}
		names[name.L] = struct{}{}
		typ, err := createIcebergType(col.Tp)
		if err != nil {
			return nil, fmt.Errorf("Iceberg column %q: %w", name.O, err)
		}
		field := iceberg.NestedField{ID: i + 1, Name: name.O, Type: typ}
		for _, opt := range col.Options {
			switch opt.Tp {
			case ast.ColumnOptionNotNull:
				field.Required = true
			case ast.ColumnOptionNull:
				field.Required = false
			case ast.ColumnOptionComment:
				field.Doc = opt.Expr.(ast.ValueExpr).GetString()
			default:
				return nil, fmt.Errorf("unsupported Iceberg CREATE TABLE option for column %q", name.O)
			}
		}
		fields = append(fields, field)
	}
	return iceberg.NewSchema(0, fields...), nil
}

func createIcebergType(tp *types.FieldType) (iceberg.Type, error) {
	if mysql.HasUnsignedFlag(tp.GetFlag()) || mysql.HasZerofillFlag(tp.GetFlag()) {
		return nil, errors.New("unsigned and zerofill types are unsupported")
	}
	switch tp.GetType() {
	case mysql.TypeTiny:
		if tp.GetFlen() == 1 {
			return iceberg.BooleanType{}, nil
		}
	case mysql.TypeLong:
		return iceberg.Int32Type{}, nil
	case mysql.TypeLonglong:
		return iceberg.Int64Type{}, nil
	case mysql.TypeFloat:
		return iceberg.Float32Type{}, nil
	case mysql.TypeDouble:
		return iceberg.Float64Type{}, nil
	case mysql.TypeNewDecimal:
		precision, scale := tp.GetFlen(), tp.GetDecimal()
		if precision >= 1 && precision <= 38 && scale >= 0 && scale <= precision && scale <= mysql.MaxDecimalScale {
			return iceberg.DecimalTypeOf(precision, scale), nil
		}
	case mysql.TypeDate:
		return iceberg.DateType{}, nil
	case mysql.TypeDuration:
		return iceberg.TimeType{}, nil
	case mysql.TypeDatetime:
		return iceberg.TimestampType{}, nil
	case mysql.TypeTimestamp:
		return iceberg.TimestampTzType{}, nil
	case mysql.TypeVarchar, mysql.TypeTinyBlob, mysql.TypeBlob, mysql.TypeMediumBlob, mysql.TypeLongBlob:
		if tp.GetCharset() == charset.CharsetBin {
			return iceberg.BinaryType{}, nil
		}
		if tp.GetCharset() == "" || tp.GetCharset() == charset.CharsetUTF8MB4 {
			return iceberg.StringType{}, nil
		}
	}
	return nil, fmt.Errorf("unsupported SQL type %s", tp.CompactStr())
}
