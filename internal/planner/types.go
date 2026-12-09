package planner

import (
	"fmt"
	"strconv"

	"github.com/apache/arrow-go/v18/arrow"

	"queryfleet/internal/expression"
	"queryfleet/internal/sqlast"
)

// check validates a scalar tree using the same type rules as execution.
// Supply a temporary typed slot for each input column or aggregate result.
// This keeps the scalar evaluator independent of grouping and table aliases.
func (p *LogicalPlan) check(e *sqlast.Expr, allowAgg bool, grouped map[column]bool) (arrow.DataType, error) {
	var fields []arrow.Field
	var lower func(*sqlast.Expr) (*sqlast.Expr, error)
	lower = func(n *sqlast.Expr) (*sqlast.Expr, error) {
		var typ arrow.DataType
		var err error
		switch n.Op {
		case "column":
			typ, err = p.resolve(n)
			if err == nil && grouped != nil && !grouped[column{n.Table, n.Text}] {
				return nil, fmt.Errorf("column %s must appear in GROUP BY or an aggregate", n)
			}
		case "aggregate":
			if !allowAgg {
				return nil, fmt.Errorf("unexpected aggregate %s", n)
			}
			typ, err = p.aggregateType(n)
			if err == nil {
				p.aggregates = append(p.aggregates, n)
			}
		default:
			scalar := *n
			scalar.Args = make([]*sqlast.Expr, len(n.Args))
			for i, a := range n.Args {
				scalar.Args[i], err = lower(a)
				if err != nil {
					return nil, err
				}
			}
			return &scalar, nil
		}
		if err != nil {
			return nil, err
		}
		slot := strconv.Itoa(len(fields))
		fields = append(fields, arrow.Field{Name: slot, Type: typ, Nullable: true})
		return &sqlast.Expr{Op: "column", Text: slot}, nil
	}

	tree, err := lower(e)
	if err != nil {
		return nil, err
	}
	program, err := expression.Bind(tree, arrow.NewSchema(fields, nil))
	if err != nil {
		return nil, err
	}
	return program.Type(), nil
}

func (p *LogicalPlan) aggregateType(e *sqlast.Expr) (arrow.DataType, error) {
	if e.Text == "count" && len(e.Args) == 0 {
		return arrow.PrimitiveTypes.Int64, nil
	}
	if len(e.Args) != 1 {
		return nil, fmt.Errorf("%s requires one argument", e.Text)
	}
	t, err := p.check(e.Args[0], false, nil)
	if err != nil {
		return nil, err
	}
	switch e.Text {
	case "count":
		return arrow.PrimitiveTypes.Int64, nil
	case "min", "max":
		return t, nil
	case "sum", "avg":
		// Widen the accumulator type before typing outer arithmetic such as
		// Q14's percentage of two sums.
		var sum arrow.DataType
		switch t.ID() {
		case arrow.INT32, arrow.INT64:
			sum = arrow.PrimitiveTypes.Int64
		case arrow.FLOAT32, arrow.FLOAT64:
			sum = arrow.PrimitiveTypes.Float64
		case arrow.DECIMAL128:
			sum = &arrow.Decimal128Type{Precision: 38, Scale: t.(*arrow.Decimal128Type).Scale}
		default:
			return nil, fmt.Errorf("%s requires a numeric argument, got %s", e.Text, t)
		}
		if e.Text == "avg" {
			return arrow.PrimitiveTypes.Float64, nil
		}
		return sum, nil
	default:
		return nil, fmt.Errorf("unknown aggregate %q", e.Text)
	}
}

func (p *LogicalPlan) checkPredicate(e *sqlast.Expr) error {
	if e == nil {
		return nil
	}
	t, err := p.check(e, false, nil)
	if err != nil {
		return err
	}
	if t.ID() != arrow.BOOL && t.ID() != arrow.NULL {
		return fmt.Errorf("expected a boolean, got %s", t)
	}
	return nil
}
