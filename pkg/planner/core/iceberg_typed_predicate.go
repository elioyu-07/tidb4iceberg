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

package core

import (
	"strings"
	"time"
	"unicode/utf8"

	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/iceberg-go"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/icebergcatalog"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tipb/go-tipb"
)

func icebergTypedPredicate(source *icebergcatalog.ScanSource, schema *expression.Schema, pred expression.Expression, name func(int) string, loc *time.Location) iceberg.BooleanExpression {
	cmp, ok := pred.(*expression.ScalarFunction)
	if !ok || len(cmp.GetArgs()) != 2 {
		return nil
	}
	sig := cmp.Function.PbCode()
	switch sig {
	case tipb.ScalarFuncSig_EQTime, tipb.ScalarFuncSig_GTTime, tipb.ScalarFuncSig_GETime, tipb.ScalarFuncSig_LTTime, tipb.ScalarFuncSig_LETime,
		tipb.ScalarFuncSig_EQDecimal, tipb.ScalarFuncSig_GTDecimal, tipb.ScalarFuncSig_GEDecimal, tipb.ScalarFuncSig_LTDecimal, tipb.ScalarFuncSig_LEDecimal,
		tipb.ScalarFuncSig_EQString:
	default:
		return nil
	}
	left, right := cmp.GetArgs()[0], cmp.GetArgs()[1]
	op := cmp.FuncName.L
	if _, constant := left.(*expression.Constant); constant {
		left, right = right, left
		switch op {
		case ast.LT:
			op = ast.GT
		case ast.LE:
			op = ast.GE
		case ast.GT:
			op = ast.LT
		case ast.GE:
			op = ast.LE
		}
	}
	col, isColumn := left.(*expression.Column)
	value, isConst := right.(*expression.Constant)
	if !isColumn || !isConst || value.DeferredExpr != nil || value.ParamMarker != nil {
		return nil
	}
	idx := schema.ColumnIndex(col)
	if idx < 0 {
		return nil
	}
	ref := iceberg.Reference(name(idx))
	typ := source.StableFieldType(int(col.ID))
	switch sig {
	case tipb.ScalarFuncSig_EQString:
		if typ == (iceberg.StringType{}) && value.Value.Kind() == types.KindString {
			chs, coll := cmp.CharsetAndCollation()
			return icebergStringEquality(ref, value.Value.GetString(), chs, coll)
		}
	case tipb.ScalarFuncSig_EQDecimal, tipb.ScalarFuncSig_GTDecimal, tipb.ScalarFuncSig_GEDecimal, tipb.ScalarFuncSig_LTDecimal, tipb.ScalarFuncSig_LEDecimal:
		decimal, ok := typ.(iceberg.DecimalType)
		if !ok || col.RetType.GetType() != mysql.TypeNewDecimal || value.Value.Kind() != types.KindMysqlDecimal {
			return nil
		}
		v := value.Value.GetMysqlDecimal()
		if int(v.GetDigitsFrac()) > decimal.Scale() {
			return nil
		}
		// String rounds to the display scale, which can move a folded comparison bound.
		number, err := decimal128.FromString(string(v.ToString()), int32(decimal.Precision()), int32(decimal.Scale()))
		if err != nil {
			return nil
		}
		return icebergOrderedPredicate(op, ref, iceberg.Decimal{Val: number, Scale: decimal.Scale()})
	default:
		if value.Value.Kind() == types.KindMysqlTime {
			return icebergTimestampPredicate(op, ref, typ, value.Value.GetMysqlTime(), loc)
		}
	}
	return nil
}

func icebergTimestampPredicate(op string, ref iceberg.UnboundTerm, typ iceberg.Type, value types.Time, loc *time.Location) iceberg.BooleanExpression {
	if value.Year() < 1 {
		return nil
	}
	if typ == (iceberg.TimestampType{}) {
		loc = time.UTC
	} else if typ != (iceberg.TimestampTzType{}) {
		return nil
	}
	instant, err := value.GoTime(loc)
	if err != nil {
		return nil
	}
	if typ == (iceberg.TimestampTzType{}) {
		// SQL compares the displayed wall clock. Only translate to an instant
		// in zones with no transitions, where the ordering is the same.
		start, end := instant.ZoneBounds()
		if !start.IsZero() || !end.IsZero() {
			return nil
		}
	}
	return icebergOrderedPredicate(op, ref, iceberg.Timestamp(instant.UnixMicro()))
}

func icebergStringEquality(ref iceberg.UnboundTerm, value, chs, coll string) iceberg.BooleanExpression {
	if !utf8.ValidString(value) {
		return nil
	}
	switch {
	case chs == charset.CharsetBin && coll == charset.CollationBin,
		chs == charset.CharsetUTF8MB4 && coll == charset.CollationUTF8MB40900Bin:
		return iceberg.EqualTo(ref, value)
	case chs == charset.CharsetUTF8MB4 && coll == charset.CollationUTF8MB4,
		chs == charset.CharsetUTF8 && coll == charset.CollationUTF8:
		// PAD SPACE equates the base value with any number of trailing spaces.
		// In byte order all those values are in [base, base + "!").
		// The original SQL predicate rejects any other values in the range.
		base := strings.TrimRight(value, " ")
		return iceberg.NewAnd(iceberg.GreaterThanEqual(ref, base), iceberg.LessThan(ref, base+"!"))
	default:
		return nil
	}
}
