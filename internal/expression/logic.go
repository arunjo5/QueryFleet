package expression

import (
	"cmp"
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"
)

// Strict operators propagate nulls. AND, OR, CASE and IS NULL have their own
// rules and therefore choose which arguments to evaluate themselves.
func strict(t arrow.DataType, a, b *Program, apply func(value, value) (value, error)) *Program {
	return &Program{typ: t, eval: func(batch arrow.RecordBatch, i int) (value, error) {
		x, err := a.eval(batch, i)
		if err != nil || x.null {
			return x, err
		}
		y, err := b.eval(batch, i)
		if err != nil || y.null {
			return y, err
		}
		return apply(x, y)
	}}
}

func is(p *Program, kind arrow.Type) bool { return p.typ.ID() == kind || p.typ.ID() == arrow.NULL }

func unary(op string, p *Program) (*Program, error) {
	switch op {
	case "-":
		return arithmetic("-", constant(integer, number(0)), p)
	case "not":
		if !is(p, arrow.BOOL) {
			return nil, fmt.Errorf("NOT requires a boolean")
		}
	case "is null", "is not null":
	default:
		return nil, fmt.Errorf("unknown unary operator %q", op)
	}
	return &Program{typ: boolean, eval: func(b arrow.RecordBatch, i int) (value, error) {
		v, err := p.eval(b, i)
		if op == "not" {
			return value{null: v.null, flag: !v.flag}, err
		}
		return value{flag: v.null == (op == "is null")}, err
	}}, nil
}

func logical(op string, args []*Program) (*Program, error) {
	if len(args) == 0 {
		return nil, fmt.Errorf("%s requires an operand", op)
	}
	for _, p := range args {
		if !is(p, arrow.BOOL) {
			return nil, fmt.Errorf("%s requires booleans, got %s", op, p.typ)
		}
	}
	// A true disjunct or false conjunct determines the result even after
	// an unknown operand. Otherwise any unknown makes the result unknown.
	decisive := op == "or"
	return &Program{typ: boolean, eval: func(batch arrow.RecordBatch, i int) (value, error) {
		unknown := false
		for _, p := range args {
			v, err := p.eval(batch, i)
			if err != nil {
				return null, err
			}
			if v.null {
				unknown = true
			} else if v.flag == decisive {
				return v, nil
			}
		}
		return value{null: unknown, flag: !decisive}, nil
	}}, nil
}

func comparison(op string, a, b *Program) (*Program, error) {
	t, err := common(a.typ, b.typ)
	if err != nil {
		return nil, err
	}
	if !numeric(t) && t.ID() != arrow.DATE32 && t.ID() != arrow.STRING && t.ID() != arrow.BOOL && t.ID() != arrow.NULL {
		return nil, fmt.Errorf("cannot compare %s", t)
	}
	return strict(boolean, coerce(a, t), coerce(b, t), func(x, y value) (value, error) {
		var order int
		switch t.ID() {
		case arrow.STRING:
			order = cmp.Compare(x.s, y.s)
		case arrow.FLOAT64, arrow.FLOAT32:
			order = cmp.Compare(x.f, y.f)
		case arrow.BOOL:
			if x.flag != y.flag {
				if x.flag {
					order = 1
				} else {
					order = -1
				}
			}
		default:
			order = x.n.Cmp(y.n)
		}
		var result bool
		switch op {
		case "=":
			result = order == 0
		case "<>":
			result = order != 0
		case "<":
			result = order < 0
		case ">":
			result = order > 0
		case "<=":
			result = order <= 0
		case ">=":
			result = order >= 0
		}
		return value{flag: result}, nil
	}), nil
}

// BETWEEN is a conjunction of inclusive comparisons. IN uses disjunction so
// a null element leaves an unmatched search unknown, never false.
func membership(op string, args []*Program) (*Program, error) {
	if len(args) < 2 || (op == "between" && len(args) != 3) {
		return nil, fmt.Errorf("invalid %s operands", op)
	}
	combine := "or"
	parts := make([]*Program, len(args)-1)
	for i, p := range args[1:] {
		test := "="
		if op == "between" {
			combine = "and"
			test = []string{">=", "<="}[i]
		}
		c, err := comparison(test, args[0], p)
		if err != nil {
			return nil, err
		}
		parts[i] = c
	}
	return logical(combine, parts)
}

func bindCase(args []*Program) (*Program, error) {
	if len(args) < 3 || len(args)%2 == 0 {
		return nil, fmt.Errorf("CASE requires WHEN/THEN pairs and ELSE")
	}
	last := len(args) - 1
	t := args[last].typ
	for i := 0; i < last; i += 2 {
		if !is(args[i], arrow.BOOL) {
			return nil, fmt.Errorf("CASE condition must be boolean")
		}
		var err error
		t, err = common(t, args[i+1].typ)
		if err != nil {
			return nil, err
		}
	}
	for i := 1; i < last; i += 2 {
		args[i] = coerce(args[i], t)
	}
	args[last] = coerce(args[last], t)
	return &Program{typ: t, eval: func(b arrow.RecordBatch, i int) (value, error) {
		for j := 0; j < last; j += 2 {
			cond, err := args[j].eval(b, i)
			if err != nil {
				return null, err
			}
			if !cond.null && cond.flag {
				return args[j+1].eval(b, i)
			}
		}
		return args[last].eval(b, i)
	}}, nil
}
