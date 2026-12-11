package planner

import (
	"fmt"
	"strconv"

	"github.com/apache/arrow-go/v18/arrow"

	"queryfleet/internal/expression"
	"queryfleet/internal/operator"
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
	var arg arrow.DataType
	switch len(e.Args) {
	case 0: // COUNT(*)
	case 1:
		t, err := p.check(e.Args[0], false, nil)
		if err != nil {
			return nil, err
		}
		arg = t
	default:
		return nil, fmt.Errorf("%s requires one argument", e.Text)
	}
	return operator.AggregateType(e.Text, arg)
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
