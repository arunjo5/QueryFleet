package execution

import (
	"errors"
	"fmt"
	"strconv"

	"queryfleet/internal/operator"
	"queryfleet/internal/planner"
	"queryfleet/internal/sqlast"
)

// Quote each identifier separately so even "a.b".c and a."b.c" stay distinct.
func ColumnName(e *sqlast.Expr) string {
	return strconv.Quote(e.Table) + "." + strconv.Quote(e.Text)
}

// A bound aggregate can occur inside a larger scalar expression (Q14) or be
// shared with ORDER BY through a SELECT alias. Map its node to a result slot
// without using formatted SQL as an identity or modifying the physical plan.
type slots map[*sqlast.Expr]string

func (s slots) rewrite(e *sqlast.Expr) *sqlast.Expr {
	if e.Op == "column" {
		return &sqlast.Expr{Op: "column", Text: ColumnName(e)}
	}
	if name, ok := s[e]; ok {
		return &sqlast.Expr{Op: "column", Text: name}
	}
	out := *e
	out.Args = make([]*sqlast.Expr, len(e.Args))
	for i, arg := range e.Args {
		out.Args[i] = s.rewrite(arg)
	}
	return &out
}

type Reduction int

const (
	Complete Reduction = iota
	Partial
	Final
)

func Groups(p *planner.PhysicalPlan) []string {
	var groups []string
	seen := map[string]bool{}
	for _, e := range p.GroupBy {
		name := ColumnName(e)
		if !seen[name] {
			groups = append(groups, name)
			seen[name] = true
		}
	}
	return groups
}

func aggregateSlots(p *planner.PhysicalPlan) slots {
	s := make(slots, len(p.Aggregates))
	for i, e := range p.Aggregates {
		s[e] = fmt.Sprintf("agg%d", i)
	}
	return s
}

// Reduce and Output take ownership even on failure, just like Join.
func Reduce(input operator.Operator, p *planner.PhysicalPlan, mode Reduction) (operator.Operator, error) {
	if mode != Final && p.Residual != nil {
		next, err := filter(input, slots{}.rewrite(p.Residual))
		if err != nil {
			return nil, errors.Join(err, input.Close())
		}
		input = next
	}
	if len(p.GroupBy)+len(p.Aggregates) == 0 {
		return input, nil
	}
	s := aggregateSlots(p)
	calls := make([]operator.Aggregate, len(p.Aggregates))
	for i, e := range p.Aggregates {
		calls[i] = operator.Aggregate{Name: e.Text, Output: s[e]}
		if mode != Final && len(e.Args) > 0 {
			calls[i].Arg = s.rewrite(e.Args[0])
		}
	}
	aggregate := operator.NewHashAggregate
	switch mode {
	case Partial:
		aggregate = operator.NewPartialAggregate
	case Final:
		aggregate = operator.NewFinalAggregate
	}
	next, err := aggregate(input, Groups(p), calls)
	if err != nil {
		return nil, errors.Join(err, input.Close())
	}
	return next, nil
}

func Output(input operator.Operator, p *planner.PhysicalPlan) (result operator.Operator, err error) {
	defer func() {
		if err != nil {
			err = errors.Join(err, input.Close())
		}
	}()
	s := aggregateSlots(p)
	if len(p.OrderBy) > 0 {
		keys := make([]sqlast.Order, len(p.OrderBy))
		for i, o := range p.OrderBy {
			keys[i] = sqlast.Order{Expr: s.rewrite(o.Expr), Desc: o.Desc}
		}
		next, err := operator.NewSort(input, keys)
		if err != nil {
			return nil, err
		}
		input = next
	}
	targets := make([]sqlast.Target, len(p.Targets))
	for i, t := range p.Targets {
		targets[i] = sqlast.Target{Expr: s.rewrite(t.Expr), Alias: t.Alias}
	}
	out, err := operator.NewCompute(input, targets, p.Output)
	if err != nil {
		return nil, err
	}
	if p.Limit == nil {
		return out, nil
	}
	input = out
	return operator.NewLimit(input, *p.Limit)
}
