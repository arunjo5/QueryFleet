package planwire

import (
	"errors"
	"fmt"

	pb "queryfleet/internal/rpcpb"
)

func validate(p *pb.PhysicalPlan, fields int) error {
	if fields == 0 || len(p.Targets) != fields || p.GetLimit() < 0 {
		return errors.New("invalid output width or limit")
	}
	n := uint32(len(p.Expressions))
	expr := func(id uint32) *pb.Expr {
		if id == 0 || id > n {
			return nil
		}
		return p.Expressions[id-1]
	}
	cols := make(map[string]map[string]bool)
	addScan := func(s *pb.Scan) bool {
		if s.GetTable() == "" || s.Rows < 0 || len(s.Columns) == 0 || s.Filter > n {
			return false
		}
		name := binding(s)
		if cols[name] != nil {
			return false
		}
		cols[name] = make(map[string]bool)
		for _, col := range s.Columns {
			if col == "" || cols[name][col] {
				return false
			}
			cols[name][col] = true
		}
		r := s.Prune
		return r == nil || (r.Min <= r.Max && cols[name][r.Column] && s.Filter != 0)
	}
	if !addScan(p.First) || p.Residual > n {
		return errors.New("invalid first scan or residual")
	}
	for _, j := range p.Joins {
		if len(j.GetKeys()) == 0 || !addScan(j.Right) {
			return errors.New("invalid join scan or empty keys")
		}
		right := binding(j.Right)
		for _, k := range j.Keys {
			l, r := expr(k.GetLeft()), expr(k.GetRight())
			if l.GetOp() != "column" || r.GetOp() != "column" || cols[l.Table] == nil || l.Table == right || r.Table != right {
				return errors.New("invalid join key")
			}
		}
	}
	for _, id := range p.GroupBy {
		if expr(id).GetOp() != "column" {
			return errors.New("invalid group key")
		}
	}
	aggs := map[uint32]bool{}
	for _, id := range p.Aggregates {
		if expr(id).GetOp() != "aggregate" || aggs[id] {
			return errors.New("invalid aggregate reference")
		}
		aggs[id] = true
	}
	for _, o := range p.OrderBy {
		if expr(o.GetExpr()) == nil {
			return errors.New("invalid sort expression")
		}
	}
	for _, t := range p.Targets {
		if expr(t.GetExpr()) == nil {
			return errors.New("invalid projection expression")
		}
	}

	// Only backward references are legal. Bound expansion as well, since a
	// tiny DAG can otherwise expand exponentially in a recursive evaluator.
	size := make([]int, n+1)
	for i, e := range p.Expressions {
		id := uint32(i + 1)
		if e == nil || !validArity(e) || (e.Op == "aggregate" && !aggs[id]) || (e.Op == "column" && !cols[e.Table][e.Text]) {
			return fmt.Errorf("invalid expression %d", id)
		}
		size[id] = 1
		for _, a := range e.Args {
			if a == 0 || a >= id {
				return fmt.Errorf("invalid child %d of expression %d", a, id)
			}
			size[id] += size[a]
			if size[id] > 65536 {
				return errors.New("expression too large")
			}
		}
	}
	return nil
}

func binding(s *pb.Scan) string {
	if s.Alias != "" {
		return s.Alias
	}
	return s.Table
}

func validArity(e *pb.Expr) bool {
	n := len(e.Args)
	switch e.Op {
	case "aggregate":
		switch e.Text {
		case "count":
			return n <= 1
		case "min", "max", "avg", "sum":
			return n == 1
		}
	case "column", "int", "decimal", "string", "bool", "date", "interval", "null":
		return n == 0
	case "not", "is null", "is not null":
		return n == 1
	case "-":
		return n == 1 || n == 2
	case "+", "*", "/", "=", "<>", "<", "<=", ">", ">=", "like", "and", "or":
		return n == 2
	case "between":
		return n == 3
	case "in":
		return n >= 2
	case "case":
		return n >= 3 && n%2 == 1
	}
	return false
}
