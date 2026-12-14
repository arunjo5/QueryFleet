package operator

import (
	"fmt"
	"math"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"

	"queryfleet/internal/sqlast"
)

// Keep sums exact across the exchange. An integer subtotal may exceed int64
// even when cancellation in another partition puts the final sum in range.
func NewPartialAggregate(input Operator, groups []string, calls []Aggregate) (Operator, error) {
	a, err := bindAggregate(input, groups, calls)
	if err != nil {
		return nil, err
	}
	a.partial = true
	fields := a.schema.Fields()
	for j, fn := range a.calls {
		if fn.name != "avg" && fn.name != "sum" {
			continue
		}
		f := &fields[len(groups)+j]
		f.Type, err = AggregateType("sum", fn.arg.Type())
		if err != nil {
			return nil, err
		}
		if f.Type.ID() == arrow.INT64 {
			f.Type = &arrow.Decimal128Type{Precision: 38}
			f.Metadata = arrow.MetadataFrom(map[string]string{"queryfleet.sum": "int64"})
		}
		if fn.name == "avg" {
			a.calls[j].countColumn = len(fields)
			fields = append(fields, arrow.Field{Name: calls[j].Output + ".count", Type: arrow.PrimitiveTypes.Int64})
		}
	}
	a.schema = arrow.NewSchema(fields, nil)
	return a, nil
}

// Bind to partial slots, since original argument columns may no longer exist.
func NewFinalAggregate(input Operator, groups []string, calls []Aggregate) (Operator, error) {
	merged := make([]Aggregate, len(calls))
	for i, c := range calls {
		merged[i] = Aggregate{Name: c.Name, Output: c.Output, Arg: &sqlast.Expr{Op: "column", Text: c.Output}}
	}
	a, err := bindAggregate(input, groups, merged)
	if err != nil {
		return nil, err
	}
	a.final = true
	fields := a.schema.Fields()
	for j, c := range calls {
		index := input.Schema().FieldIndices(c.Output)[0]
		f := input.Schema().Field(index)
		switch c.Name {
		case "count":
			if f.Type.ID() != arrow.INT64 {
				return nil, fmt.Errorf("invalid count state for %q", c.Output)
			}
		case "avg":
			ids := input.Schema().FieldIndices(c.Output + ".count")
			if len(ids) != 1 || input.Schema().Field(ids[0]).Type.ID() != arrow.INT64 {
				return nil, fmt.Errorf("missing count for %q", c.Output)
			}
			a.calls[j].countColumn = ids[0]
		case "sum":
			if kind, _ := f.Metadata.GetValue("queryfleet.sum"); kind == "int64" {
				fields[len(groups)+j].Type = arrow.PrimitiveTypes.Int64
			}
		}
	}
	a.schema = arrow.NewSchema(fields, nil)
	return a, nil
}

func (s *accumulator) mergeCount(values arrow.Array, i int) error {
	n := values.(*array.Int64).Value(i)
	if values.IsNull(i) || n < 0 || n > math.MaxInt64-s.count {
		return fmt.Errorf("invalid or overflowing partial count")
	}
	s.count += n
	return nil
}
