// Package expression binds SQL scalar expressions to Arrow columns.
package expression

import (
	"context"
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
)

// Program is immutable. Binding resolves names and types once, before any
// batches are read. Each batch needs just one output builder, even for CASE.
type Program struct {
	typ    arrow.DataType
	eval   evaluator
	input  *arrow.Schema
	column int // One-based so zero means a computed expression.
}

func (p *Program) Type() arrow.DataType { return p.typ }

// A value lives only while evaluating a row. The program supplies its type,
// so integer, decimal and date values can share one exact unscaled number.
type value struct {
	null, flag bool
	n          decimal128.Num
	f          float64
	s          string
}

type evaluator func(arrow.RecordBatch, int) (value, error)

var (
	null     = value{null: true}
	boolean  = arrow.FixedWidthTypes.Boolean
	integer  = arrow.PrimitiveTypes.Int64
	floating = arrow.PrimitiveTypes.Float64
	date     = arrow.FixedWidthTypes.Date32
)

func number(x int64) value   { return value{n: decimal128.FromI64(x)} }
func (v value) int64() int64 { return int64(v.n.LowBits()) }

func constant(t arrow.DataType, v value) *Program {
	return &Program{typ: t, eval: func(arrow.RecordBatch, int) (value, error) { return v, nil }}
}

// Eval borrows the input and returns one owned Arrow array.
func (p *Program) Eval(ctx context.Context, b arrow.RecordBatch) (arrow.Array, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// A physical batch can omit table qualifiers, but the slots used by the
	// compiled evaluators must still contain the types bound by the planner.
	if p.input != nil && p.input != b.Schema() {
		for i := range p.input.NumFields() {
			if i >= int(b.NumCols()) || !arrow.TypeEqual(b.Column(i).DataType(), p.input.Field(i).Type) {
				return nil, fmt.Errorf("batch does not match bound column %d", i)
			}
		}
	}
	if p.column != 0 {
		c := b.Column(p.column - 1)
		c.Retain()
		return c, nil
	}
	out := array.NewBuilder(compute.GetAllocator(ctx), p.typ)
	defer out.Release()
	out.Reserve(int(b.NumRows()))
	for row := range int(b.NumRows()) {
		if row%1024 == 0 && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		v, err := p.eval(b, row)
		if err != nil {
			return nil, fmt.Errorf("row %d: %w", row, err)
		}
		if v.null {
			out.AppendNull()
			continue
		}
		switch dst := out.(type) {
		case *array.Int32Builder:
			dst.Append(int32(v.int64()))
		case *array.Int64Builder:
			dst.Append(v.int64())
		case *array.Decimal128Builder:
			dst.Append(v.n)
		case *array.Float64Builder:
			dst.Append(v.f)
		case *array.Float32Builder:
			dst.Append(float32(v.f))
		case *array.Date32Builder:
			dst.Append(arrow.Date32(v.int64()))
		case *array.BooleanBuilder:
			dst.Append(v.flag)
		case *array.StringBuilder:
			dst.Append(v.s)
		default:
			return nil, fmt.Errorf("unsupported result type %s", p.typ)
		}
	}
	return out.NewArray(), nil
}

func read(col arrow.Array, i int) (value, error) {
	// Arrow Null arrays have no validity bitmap. Every slot is null.
	if col.DataType().ID() == arrow.NULL || col.IsNull(i) {
		return null, nil
	}
	switch a := col.(type) {
	case *array.Int32:
		return number(int64(a.Value(i))), nil
	case *array.Int64:
		return number(a.Value(i)), nil
	case *array.Decimal128:
		return value{n: a.Value(i)}, nil
	case *array.Float64:
		return value{f: a.Value(i)}, nil
	case *array.Float32:
		return value{f: float64(a.Value(i))}, nil
	case *array.Date32:
		return number(int64(a.Value(i))), nil
	case *array.Boolean:
		return value{flag: a.Value(i)}, nil
	case *array.String:
		return value{s: a.Value(i)}, nil
	default:
		return value{}, fmt.Errorf("unsupported scalar input %s", col.DataType())
	}
}
