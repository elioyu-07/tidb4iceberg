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
	"encoding/base64"
	"fmt"
	"math"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
)

// icebergJSONValue preserves nested Iceberg values in a JSON-compatible tree.
// Decimal and temporal values use strings rather than lossy JSON numbers.
// Binary uses base64; maps use key/value records to preserve non-string keys.
func icebergJSONValue(data arrow.Array, row, depth int) (any, error) {
	if depth > 100 {
		return nil, fmt.Errorf("Iceberg nested value exceeds the maximum depth")
	}
	if data.IsNull(row) {
		return nil, nil
	}
	switch a := data.(type) {
	case *array.Struct:
		out := make(map[string]any, a.NumField())
		typ := a.DataType().(*arrow.StructType)
		for i := range a.NumField() {
			name := typ.Field(i).Name
			if _, duplicate := out[name]; duplicate {
				return nil, fmt.Errorf("duplicate Iceberg struct field %q", name)
			}
			v, err := icebergJSONValue(a.Field(i), row, depth+1)
			if err != nil {
				return nil, err
			}
			out[name] = v
		}
		return out, nil
	case *array.Map:
		lo, hi := a.ValueOffsets(row)
		out := make([]any, 0, hi-lo)
		for i := lo; i < hi; i++ {
			k, err := icebergJSONValue(a.Keys(), int(i), depth+1)
			if err != nil {
				return nil, err
			}
			if k == nil {
				return nil, fmt.Errorf("Iceberg map key is NULL")
			}
			v, err := icebergJSONValue(a.Items(), int(i), depth+1)
			if err != nil {
				return nil, err
			}
			out = append(out, map[string]any{"key": k, "value": v})
		}
		return out, nil
	case array.ListLike:
		lo, hi := a.ValueOffsets(row)
		out := make([]any, 0, hi-lo)
		for i := lo; i < hi; i++ {
			v, err := icebergJSONValue(a.ListValues(), int(i), depth+1)
			if err != nil {
				return nil, err
			}
			out = append(out, v)
		}
		return out, nil
	case *array.Boolean:
		return a.Value(row), nil
	case *array.Int32:
		return int64(a.Value(row)), nil
	case *array.Int64:
		return a.Value(row), nil
	case *array.Float32:
		return icebergJSONFloat(float64(a.Value(row)))
	case *array.Float64:
		return icebergJSONFloat(a.Value(row))
	case *array.String:
		return a.Value(row), nil
	case *array.LargeString:
		return a.Value(row), nil
	case *array.Binary:
		return base64.StdEncoding.EncodeToString(a.Value(row)), nil
	case *array.LargeBinary:
		return base64.StdEncoding.EncodeToString(a.Value(row)), nil
	case *array.FixedSizeBinary:
		return base64.StdEncoding.EncodeToString(a.Value(row)), nil
	case *extensions.UUIDArray:
		return a.Value(row).String(), nil
	case *array.Decimal128:
		return a.Value(row).ToString(a.DataType().(*arrow.Decimal128Type).Scale), nil
	case *array.Date32:
		return a.Value(row).ToTime().Format("2006-01-02"), nil
	case *array.Time64:
		return a.Value(row).ToTime(a.DataType().(*arrow.Time64Type).Unit).Format("15:04:05.999999"), nil
	case *array.Timestamp:
		typ := a.DataType().(*arrow.TimestampType)
		t := a.Value(row).ToTime(typ.Unit).UTC()
		if typ.TimeZone != "" {
			return t.Format(time.RFC3339Nano), nil
		}
		return t.Format("2006-01-02T15:04:05.999999999"), nil
	default:
		return nil, fmt.Errorf("unsupported Arrow nested value type %s", data.DataType())
	}
}

func icebergJSONFloat(v float64) (any, error) {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return nil, fmt.Errorf("non-finite floating-point value cannot be represented as JSON")
	}
	return v, nil
}
