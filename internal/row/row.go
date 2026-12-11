// Package row implements the few row-level operations shared by hash and
// ordering operators. Values remain in Arrow arrays between operators.
package row

import (
	"cmp"
	"encoding/binary"
	"fmt"
	"math"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
)

// Supported must be checked once at binding time, before Key or Compare.
func Supported(dt arrow.DataType) bool {
	switch dt.ID() {
	case arrow.INT32, arrow.INT64, arrow.DECIMAL128, arrow.FLOAT32, arrow.FLOAT64,
		arrow.DATE32, arrow.STRING, arrow.BOOL, arrow.NULL:
		return true
	}
	return false
}

// Key encodes a tuple in a reusable buffer. Schemas fix each position's type,
// so only variable-length strings need lengths. Validity bytes distinguish
// zero values from NULL. GROUP BY keeps null keys, while joins discard them.
func Key(dst []byte, cols []arrow.Array, i int) ([]byte, bool) {
	hasNull := false
	for _, col := range cols {
		if col.DataType().ID() == arrow.NULL || col.IsNull(i) {
			dst = append(dst, 0)
			hasNull = true
			continue
		}
		dst = append(dst, 1)
		switch a := col.(type) {
		case *array.Int32:
			dst = binary.LittleEndian.AppendUint64(dst, uint64(int64(a.Value(i))))
		case *array.Int64:
			dst = binary.LittleEndian.AppendUint64(dst, uint64(a.Value(i)))
		case *array.Date32:
			dst = binary.LittleEndian.AppendUint32(dst, uint32(a.Value(i)))
		case *array.Decimal128:
			n := a.Value(i)
			dst = binary.LittleEndian.AppendUint64(dst, uint64(n.HighBits()))
			dst = binary.LittleEndian.AppendUint64(dst, n.LowBits())
		case *array.Float32:
			dst = appendFloat(dst, float64(a.Value(i)))
		case *array.Float64:
			dst = appendFloat(dst, a.Value(i))
		case *array.Boolean:
			dst = append(dst, boolByte(a.Value(i)))
		case *array.String:
			v := a.Value(i)
			dst = binary.AppendUvarint(dst, uint64(len(v)))
			dst = append(dst, v...)
		default:
			panic("unbound key type")
		}
	}
	return dst, hasNull
}

func boolByte(v bool) byte {
	if v {
		return 1
	}
	return 0
}

// Match comparison equality for the two signed zeroes and NaN payloads.
func appendFloat(dst []byte, v float64) []byte {
	if v == 0 {
		return binary.LittleEndian.AppendUint64(dst, 0)
	}
	if math.IsNaN(v) {
		v = math.NaN()
	}
	return binary.LittleEndian.AppendUint64(dst, math.Float64bits(v))
}

// Compare compares two non-null values with the same bound type. The caller
// chooses null ordering independently of the ascending/descending direction.
func Compare(a arrow.Array, i int, b arrow.Array, j int) int {
	switch x := a.(type) {
	case *array.Int32:
		return cmp.Compare(x.Value(i), b.(*array.Int32).Value(j))
	case *array.Int64:
		return cmp.Compare(x.Value(i), b.(*array.Int64).Value(j))
	case *array.Date32:
		return cmp.Compare(x.Value(i), b.(*array.Date32).Value(j))
	case *array.Decimal128:
		return x.Value(i).Cmp(b.(*array.Decimal128).Value(j))
	case *array.Float32:
		return cmp.Compare(x.Value(i), b.(*array.Float32).Value(j))
	case *array.Float64:
		return cmp.Compare(x.Value(i), b.(*array.Float64).Value(j))
	case *array.Boolean:
		return cmp.Compare(boolByte(x.Value(i)), boolByte(b.(*array.Boolean).Value(j)))
	case *array.String:
		return cmp.Compare(x.Value(i), b.(*array.String).Value(j))
	default:
		panic("unbound comparison type")
	}
}

// Append copies one value into a builder for the same bound Arrow type.
func Append(dst array.Builder, src arrow.Array, i int) error {
	if src.DataType().ID() == arrow.NULL || src.IsNull(i) {
		dst.AppendNull()
		return nil
	}
	switch a := src.(type) {
	case *array.Int32:
		dst.(*array.Int32Builder).Append(a.Value(i))
	case *array.Int64:
		dst.(*array.Int64Builder).Append(a.Value(i))
	case *array.Date32:
		dst.(*array.Date32Builder).Append(a.Value(i))
	case *array.Decimal128:
		dst.(*array.Decimal128Builder).Append(a.Value(i))
	case *array.Boolean:
		dst.(*array.BooleanBuilder).Append(a.Value(i))
	case *array.Float32:
		dst.(*array.Float32Builder).Append(a.Value(i))
	case *array.Float64:
		dst.(*array.Float64Builder).Append(a.Value(i))
	case *array.String:
		dst.(*array.StringBuilder).Append(a.Value(i))
	default:
		return fmt.Errorf("unsupported row type %s", src.DataType())
	}
	return nil
}
