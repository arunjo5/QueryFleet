package operator

import (
	"fmt"
	"math"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"

	"queryfleet/internal/row"
)

// AggregateType is shared by planning and execution. The nil type represents
// COUNT(*), while arrow.Null represents an expression such as COUNT(NULL).
func AggregateType(name string, arg arrow.DataType) (arrow.DataType, error) {
	if arg == nil && name != "count" {
		return nil, fmt.Errorf("%s requires an argument", name)
	}
	switch name {
	case "count":
		return arrow.PrimitiveTypes.Int64, nil
	case "min", "max":
		if !row.Supported(arg) {
			return nil, fmt.Errorf("%s does not support %s", name, arg)
		}
		return arg, nil
	case "sum", "avg":
		var sum arrow.DataType
		switch arg.ID() {
		case arrow.INT32, arrow.INT64, arrow.NULL: // A bare NULL never contributes to the sum.
			sum = arrow.PrimitiveTypes.Int64
		case arrow.FLOAT32, arrow.FLOAT64:
			sum = arrow.PrimitiveTypes.Float64
		case arrow.DECIMAL128:
			sum = &arrow.Decimal128Type{Precision: 38, Scale: arg.(*arrow.Decimal128Type).Scale}
		default:
			return nil, fmt.Errorf("%s requires a numeric argument, got %s", name, arg)
		}
		if name == "avg" {
			return arrow.PrimitiveTypes.Float64, nil
		}
		return sum, nil
	default:
		return nil, fmt.Errorf("unknown aggregate %q", name)
	}
}

type accumulator struct {
	count    int64
	exact    decimal128.Num
	floating float64
	best     arrow.Array
	index    int
}

func (s *accumulator) add(name string, values, counts arrow.Array, i int) error {
	if counts != nil {
		if err := s.mergeCount(counts, i); err != nil {
			return err
		}
	}
	if values != nil && (values.DataType().ID() == arrow.NULL || values.IsNull(i)) {
		return nil
	}
	if counts == nil {
		s.count++
	}
	switch name {
	case "count":
		return nil
	case "min", "max":
		if s.best != nil {
			cmp := row.Compare(values, i, s.best, s.index)
			if (name == "min" && cmp >= 0) || (name == "max" && cmp <= 0) {
				return nil
			}
			s.best.Release()
		}
		// Keep the winning array alive across batches, including strings
		// whose bytes would otherwise disappear when the input is released.
		values.Retain()
		s.best, s.index = values, i
		return nil
	}

	// SUM and AVG share an exact unscaled total until finalization.
	var n decimal128.Num
	switch v := values.(type) {
	case *array.Int32:
		n = decimal128.FromI64(int64(v.Value(i)))
	case *array.Int64:
		n = decimal128.FromI64(v.Value(i))
	case *array.Decimal128:
		n = v.Value(i)
	case *array.Float32:
		s.floating += float64(v.Value(i))
		return nil
	case *array.Float64:
		s.floating += v.Value(i)
		return nil
	default:
		return fmt.Errorf("unsupported sum type %s", values.DataType())
	}
	s.exact = s.exact.Add(n)
	if !s.exact.FitsInPrecision(38) || s.exact.Abs().HighBits() < 0 {
		return fmt.Errorf("%s overflow", name)
	}
	return nil
}

func (s *accumulator) emit(fn boundAggregate, out array.Builder) error {
	switch {
	case fn.name == "count":
		out.(*array.Int64Builder).Append(s.count)
	case s.count == 0:
		out.AppendNull()
	case s.best != nil:
		return row.Append(out, s.best, s.index)
	case fn.name == "avg":
		// Fold the decimal scale into the divisor. Converting to the scaled
		// sum first would round it before the division by the row count.
		divisor := float64(s.count)
		if d, ok := fn.arg.Type().(*arrow.Decimal128Type); ok {
			divisor *= math.Pow10(int(d.Scale))
		}
		total := s.floating + s.exact.ToFloat64(0)
		out.(*array.Float64Builder).Append(total / divisor)
	default:
		switch dst := out.(type) {
		case *array.Decimal128Builder:
			dst.Append(s.exact)
		case *array.Int64Builder:
			n := int64(s.exact.LowBits())
			if decimal128.FromI64(n) != s.exact {
				return fmt.Errorf("integer sum overflow")
			}
			dst.Append(n)
		case *array.Float64Builder:
			dst.Append(s.floating)
		}
	}
	return nil
}
