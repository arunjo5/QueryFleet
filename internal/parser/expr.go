package parser

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	pg "github.com/pganalyze/pg_query_go/v6"

	"queryfleet/internal/sqlast"
)

func expr(n *pg.Node) (*sqlast.Expr, error) {
	switch v := n.Node.(type) {
	case *pg.Node_ColumnRef:
		fields := v.ColumnRef.Fields
		if len(fields) > 2 {
			return nil, errors.New("expected column or table.column")
		}
		e := &sqlast.Expr{Op: "column"}
		if len(fields) == 2 {
			e.Table = fields[0].GetString_().Sval
		}
		last := fields[len(fields)-1]
		if last.GetAStar() != nil {
			e.Op = "star"
		} else {
			e.Text = last.GetString_().Sval
		}
		return e, nil
	case *pg.Node_AConst:
		return literal(v.AConst)
	case *pg.Node_TypeCast:
		return temporal(v.TypeCast)
	case *pg.Node_AExpr:
		return operation(v.AExpr)
	case *pg.Node_NullTest:
		op := "is null"
		if v.NullTest.Nulltesttype == pg.NullTestType_IS_NOT_NULL {
			op = "is not null"
		}
		return call(op, v.NullTest.Arg)
	case *pg.Node_BoolExpr:
		b := v.BoolExpr
		if b.Boolop == pg.BoolExprType_NOT_EXPR {
			return call("not", b.Args...)
		}
		op := "and"
		if b.Boolop == pg.BoolExprType_OR_EXPR {
			op = "or"
		}
		// PostgreSQL flattens chains of AND and OR. Keep operators binary
		// so a planner can split only top-level conjunctions.
		out, err := expr(b.Args[0])
		if err != nil {
			return nil, err
		}
		for _, child := range b.Args[1:] {
			next, err := expr(child)
			if err != nil {
				return nil, err
			}
			out = &sqlast.Expr{Op: op, Args: []*sqlast.Expr{out, next}}
		}
		return out, nil
	case *pg.Node_FuncCall:
		return aggregate(v.FuncCall)
	case *pg.Node_CaseExpr:
		c := v.CaseExpr
		if c.Arg != nil {
			return nil, errors.New("only searched CASE WHEN is supported")
		}
		var nodes []*pg.Node
		for _, branch := range c.Args {
			w := branch.GetCaseWhen()
			nodes = append(nodes, w.Expr, w.Result)
		}
		if c.Defresult != nil {
			return call("case", append(nodes, c.Defresult)...)
		}
		e, err := call("case", nodes...)
		if err == nil {
			e.Args = append(e.Args, &sqlast.Expr{Op: "null"})
		}
		return e, err
	default:
		return nil, fmt.Errorf("unsupported SQL expression %T", v)
	}
}

func call(op string, nodes ...*pg.Node) (*sqlast.Expr, error) {
	e := &sqlast.Expr{Op: op}
	for _, n := range nodes {
		arg, err := expr(n)
		if err != nil {
			return nil, err
		}
		e.Args = append(e.Args, arg)
	}
	return e, nil
}

func operation(a *pg.A_Expr) (*sqlast.Expr, error) {
	if len(a.Name) != 1 {
		return nil, errors.New("qualified operators are unsupported")
	}
	op := a.Name[0].GetString_().Sval
	var negate bool
	args := []*pg.Node{a.Lexpr, a.Rexpr}
	switch a.Kind {
	case pg.A_Expr_Kind_AEXPR_OP:
		if a.Lexpr == nil && op == "-" {
			return call(op, a.Rexpr)
		}
		switch op {
		case "+", "-", "*", "/", "=", "<>", "<", "<=", ">", ">=":
			if a.Lexpr != nil && a.Rexpr != nil {
				return call(op, args...)
			}
		}
		return nil, fmt.Errorf("unsupported operator %q", op)
	case pg.A_Expr_Kind_AEXPR_LIKE:
		negate, op = op == "!~~", "like"
	case pg.A_Expr_Kind_AEXPR_IN:
		negate, op = op == "<>", "in"
		args = append(args[:1], a.Rexpr.GetList().Items...)
	case pg.A_Expr_Kind_AEXPR_BETWEEN, pg.A_Expr_Kind_AEXPR_NOT_BETWEEN:
		negate, op = a.Kind == pg.A_Expr_Kind_AEXPR_NOT_BETWEEN, "between"
		args = append(args[:1], a.Rexpr.GetList().Items...)
	default:
		return nil, fmt.Errorf("unsupported operator %q", op)
	}
	e, err := call(op, args...)
	if err == nil && negate {
		e = &sqlast.Expr{Op: "not", Args: []*sqlast.Expr{e}}
	}
	return e, err
}

func aggregate(f *pg.FuncCall) (*sqlast.Expr, error) {
	if len(f.Funcname) != 1 || f.AggDistinct || f.AggFilter != nil || len(f.AggOrder) != 0 ||
		f.AggWithinGroup || f.Over != nil || f.FuncVariadic {
		return nil, errors.New("only plain aggregate calls are supported")
	}
	name := f.Funcname[0].GetString_().Sval
	switch name {
	case "sum", "count", "min", "max", "avg":
	default:
		return nil, fmt.Errorf("unsupported function %q", name)
	}
	if (f.AggStar && name != "count") || (!f.AggStar && len(f.Args) != 1) {
		return nil, fmt.Errorf("%s requires one argument and only count accepts *", name)
	}
	e, err := call("aggregate", f.Args...)
	if err == nil {
		e.Text = name
	}
	return e, err
}

func literal(c *pg.A_Const) (*sqlast.Expr, error) {
	switch {
	case c.Isnull:
		return &sqlast.Expr{Op: "null"}, nil
	case c.GetSval() != nil:
		return &sqlast.Expr{Op: "string", Text: c.GetSval().Sval}, nil
	case c.GetBoolval() != nil:
		return &sqlast.Expr{Op: "bool", Text: strconv.FormatBool(c.GetBoolval().Boolval)}, nil
	case c.GetIval() != nil:
		return &sqlast.Expr{Op: "int", Text: strconv.FormatInt(int64(c.GetIval().Ival), 10)}, nil
	case c.GetFval() != nil:
		// PostgreSQL stores integer tokens outside int32 as Float strings.
		// Preserve the original digits until we bind to an Arrow type.
		text := c.GetFval().Fval
		op := "int"
		if strings.ContainsAny(text, ".eE") {
			op = "decimal"
		}
		return &sqlast.Expr{Op: op, Text: text}, nil
	default:
		return nil, errors.New("unsupported literal")
	}
}

func temporal(c *pg.TypeCast) (*sqlast.Expr, error) {
	t := c.TypeName
	s := c.Arg.GetAConst().GetSval()
	if s == nil || len(t.ArrayBounds) > 0 || len(t.Names) == 0 || len(t.Names) > 2 ||
		(len(t.Names) == 2 && t.Names[0].GetString_().Sval != "pg_catalog") {
		return nil, errors.New("only DATE and INTERVAL string literals are supported casts")
	}
	name := t.Names[len(t.Names)-1].GetString_().Sval
	text := s.Sval
	if name == "interval" && len(t.Typmods) != 0 {
		// INTERVAL '3' MONTH stores the unit in PostgreSQL's INTERVAL_MASK.
		mask := t.Typmods[0].GetAConst().GetIval().GetIval()
		unit := map[int32]string{2: "month", 4: "year", 8: "day"}[mask]
		if len(t.Typmods) != 1 || unit == "" {
			return nil, errors.New("expected DAY, MONTH or YEAR interval")
		}
		text += " " + unit
	} else if (name != "date" && name != "interval") || len(t.Typmods) != 0 {
		return nil, fmt.Errorf("unsupported cast to %q", name)
	}
	return &sqlast.Expr{Op: name, Text: text}, nil
}
