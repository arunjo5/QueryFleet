package expression

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"

	"queryfleet/internal/sqlast"
)

// Bind resolves column names against schema. Table aliases are resolved in the
// planner, which supplies an unambiguous name in each column's Text.
func Bind(e *sqlast.Expr, schema *arrow.Schema) (*Program, error) {
	p, err := bind(e, schema)
	if err != nil {
		return nil, err
	}
	p.input = schema
	return p, nil
}

func bind(e *sqlast.Expr, schema *arrow.Schema) (*Program, error) {
	if e == nil {
		return nil, fmt.Errorf("missing expression")
	}
	if len(e.Args) == 0 {
		return leaf(e, schema)
	}
	if len(e.Args) == 2 && (e.Op == "+" || e.Op == "-") && e.Args[1] != nil && e.Args[1].Op == "interval" {
		return bindDate(e, schema)
	}
	args := make([]*Program, len(e.Args))
	for i, arg := range e.Args {
		p, err := bind(arg, schema)
		if err != nil {
			return nil, err
		}
		args[i] = p
	}
	switch e.Op {
	case "and", "or":
		return logical(e.Op, args)
	case "case":
		return bindCase(args)
	case "in", "between":
		return membership(e.Op, args)
	}
	if len(args) == 1 {
		return unary(e.Op, args[0])
	}
	if len(args) == 2 {
		a, b := args[0], args[1]
		switch e.Op {
		case "+", "-", "*", "/":
			return arithmetic(e.Op, a, b)
		case "=", "<>", "<", "<=", ">", ">=":
			return comparison(e.Op, a, b)
		case "like":
			if e.Args[1].Op != "string" {
				return nil, fmt.Errorf("LIKE requires a literal pattern")
			}
			pattern := e.Args[1].Text
			prefix := strings.TrimSuffix(pattern, "%")
			if strings.ContainsAny(prefix, "%_\\") || !is(a, arrow.STRING) {
				return nil, fmt.Errorf("LIKE supports only string prefixes and an optional trailing %%")
			}
			return strict(boolean, a, b, func(x, y value) (value, error) {
				return value{flag: x.s == prefix || (prefix != pattern && strings.HasPrefix(x.s, prefix))}, nil
			}), nil
		}
	}
	return nil, fmt.Errorf("unsupported scalar expression %q with %d arguments", e.Op, len(args))
}

func leaf(e *sqlast.Expr, schema *arrow.Schema) (*Program, error) {
	switch e.Op {
	case "column":
		if schema == nil || len(schema.FieldIndices(e.Text)) != 1 {
			return nil, fmt.Errorf("unknown or ambiguous column %q", e.Text)
		}
		index := schema.FieldIndices(e.Text)[0]
		if d, ok := schema.Field(index).Type.(*arrow.Decimal128Type); ok && (d.Scale < 0 || d.Scale > 38) {
			return nil, fmt.Errorf("unsupported decimal scale %d", d.Scale)
		}
		return &Program{typ: schema.Field(index).Type, column: index + 1, eval: func(b arrow.RecordBatch, i int) (value, error) {
			return read(b.Column(index), i)
		}}, nil
	case "null":
		return constant(arrow.Null, null), nil
	case "bool":
		x, err := strconv.ParseBool(e.Text)
		if err != nil {
			return nil, err
		}
		return constant(boolean, value{flag: x}), nil
	case "string":
		return constant(arrow.BinaryTypes.String, value{s: e.Text}), nil
	case "int":
		x, err := strconv.ParseInt(e.Text, 10, 64)
		if err != nil {
			return nil, err
		}
		return constant(integer, number(x)), nil
	case "decimal":
		return decimalLiteral(e.Text)
	case "date":
		x, err := time.Parse(time.DateOnly, e.Text)
		if err != nil {
			return nil, err
		}
		return constant(date, number(int64(arrow.Date32FromTime(x)))), nil
	}
	return nil, fmt.Errorf("unsupported scalar expression %q", e.Op)
}

// ConstantInt is used only for conservative Parquet pruning. A column,
// non-integral expression or failed evaluation cannot supply a bound.
func ConstantInt(e *sqlast.Expr) (int64, bool) {
	p, err := Bind(e, nil)
	if err != nil || (p.typ.ID() != arrow.INT64 && p.typ.ID() != arrow.DATE32) {
		return 0, false
	}
	v, err := p.eval(nil, 0)
	return v.int64(), err == nil && !v.null
}
