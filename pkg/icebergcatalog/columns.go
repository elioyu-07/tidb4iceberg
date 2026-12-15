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
	"fmt"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/charset"
	pmodel "github.com/pingcap/tidb/pkg/parser/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
)

// TableInfo translates Iceberg field IDs and public columns for SQL name resolution.
func TableInfo(tbl *table.Table) (*model.TableInfo, error) {
	return tableInfo(tbl, tbl.Schema())
}

// TableInfo returns the schema the SQL planner should use for this scan.
func (s *ScanSource) TableInfo() (*model.TableInfo, error) {
	if s.snapshotID == 0 {
		return TableInfo(s.Table)
	}
	schema, err := s.Table.Scan(table.WithSnapshotID(s.snapshotID)).Projection()
	if err != nil {
		return nil, err
	}
	return tableInfo(s.Table, schema)
}

func tableInfo(tbl *table.Table, schema *iceberg.Schema) (*model.TableInfo, error) {
	if tbl.Metadata().Version() < 1 || tbl.Metadata().Version() > 2 {
		return nil, fmt.Errorf("unsupported Iceberg format version %d", tbl.Metadata().Version())
	}
	identifier := tbl.Identifier()
	info := &model.TableInfo{
		Name: pmodel.NewCIStr(identifier[len(identifier)-1]), State: model.StatePublic,
		Charset: mysql.DefaultCharset, Collate: mysql.DefaultCollationName,
	}
	seen := make(map[string]struct{})
	for offset, field := range schema.Fields() {
		name := pmodel.NewCIStr(field.Name)
		if _, exists := seen[name.L]; exists || !config.ValidIcebergIdentifier(name.O) {
			return nil, fmt.Errorf("invalid or ambiguous Iceberg column name %q", name.O)
		}
		seen[name.L] = struct{}{}
		tp, err := fieldType(field.Type)
		if err != nil {
			return nil, err
		}
		if field.Required {
			tp.AddFlag(mysql.NotNullFlag)
		}
		info.Columns = append(info.Columns, &model.ColumnInfo{
			ID: int64(field.ID), Name: name, Offset: offset, State: model.StatePublic, FieldType: *tp, Comment: field.Doc,
		})
	}
	return info, nil
}

func fieldType(iceType iceberg.Type) (*types.FieldType, error) {
	switch tp := iceType.(type) {
	case iceberg.BooleanType:
		return types.NewFieldType(mysql.TypeTiny), nil
	case iceberg.Int32Type:
		return types.NewFieldType(mysql.TypeLong), nil
	case iceberg.Int64Type:
		return types.NewFieldType(mysql.TypeLonglong), nil
	case iceberg.Float32Type:
		return types.NewFieldType(mysql.TypeFloat), nil
	case iceberg.Float64Type:
		return types.NewFieldType(mysql.TypeDouble), nil
	case iceberg.DateType:
		return types.NewFieldType(mysql.TypeDate), nil
	case iceberg.TimeType:
		out := types.NewFieldType(mysql.TypeDuration)
		out.SetDecimal(6)
		return out, nil
	case iceberg.TimestampType, iceberg.TimestampTzType:
		typ := mysql.TypeDatetime
		if _, withZone := tp.(iceberg.TimestampTzType); withZone {
			typ = mysql.TypeTimestamp
		}
		out := types.NewFieldType(typ)
		out.SetDecimal(6)
		return out, nil
	case iceberg.StringType:
		return types.NewFieldTypeWithCollation(mysql.TypeLongBlob, mysql.DefaultCollationName, mysql.MaxLongBlobWidth), nil
	case iceberg.BinaryType:
		return types.NewFieldType(mysql.TypeLongBlob), nil
	case *iceberg.StructType, *iceberg.ListType, *iceberg.MapType:
		return types.NewFieldTypeWithCollation(mysql.TypeJSON, charset.CollationBin, mysql.MaxLongBlobWidth), nil
	case iceberg.UUIDType:
		return types.NewFieldTypeWithCollation(mysql.TypeVarchar, mysql.DefaultCollationName, 36), nil
	case iceberg.FixedType:
		// Preserve the bytes rather than padding a value with SQL BINARY
		// semantics. Very wide FIXED fields use the binary BLOB wire type.
		length := tp.Len()
		if length <= 0 || uint64(length) > mysql.MaxLongBlobWidth {
			return nil, fmt.Errorf("unsupported Iceberg fixed length %d", length)
		}
		t := byte(mysql.TypeVarchar)
		if length > mysql.MaxFieldVarCharLength {
			t = mysql.TypeLongBlob
		}
		ft := types.NewFieldTypeWithCollation(t, charset.CollationBin, length)
		ft.AddFlag(mysql.BinaryFlag)
		return ft, nil
	case iceberg.DecimalType:
		if tp.Scale() > mysql.MaxDecimalScale {
			return nil, fmt.Errorf("unsupported Iceberg decimal scale %d", tp.Scale())
		}
		out := types.NewFieldType(mysql.TypeNewDecimal)
		out.SetFlen(tp.Precision())
		out.SetDecimal(tp.Scale())
		return out, nil
	default:
		return nil, fmt.Errorf("unsupported Iceberg column type %s", iceType)
	}
}
