package planner

import (
	"fmt"
	"strings"

	"queryfleet/internal/sqlast"
)

// Explain lists operators in data-flow order. Each join consumes the previous
// result on the left and the most recently listed scan on the right.
func (p *PhysicalPlan) Explain() string {
	var b strings.Builder
	line := func(op, details string) { fmt.Fprintf(&b, "%s %s\n", op, details) }
	scan := func(s Scan) {
		name := s.Table.Name
		if s.Table.Alias != "" {
			name += " AS " + s.Table.Alias
		}
		detail := name + " [" + strings.Join(s.Columns, ", ") + "]"
		if r := s.Range; r != nil {
			detail += fmt.Sprintf(" prune %s [%d, %d]", r.Column, r.Min, r.Max)
		}
		line("ParquetScan", detail)
		if s.Filter != nil {
			line("Filter", s.Filter.String())
		}
	}
	scan(p.First)
	for _, j := range p.Joins {
		scan(j.Right)
		var keys []string
		for _, k := range j.Keys {
			keys = append(keys, k.Left.String()+" = "+k.Right.String())
		}
		build := "right"
		if j.BuildLeft {
			build = "left"
		}
		line("HashJoin", strings.Join(keys, " AND ")+" build="+build)
	}
	if p.Residual != nil {
		line("Filter", p.Residual.String())
	}
	if len(p.GroupBy)+len(p.Aggregates) > 0 {
		line("HashAggregate", "group ["+exprList(p.GroupBy)+"] compute ["+exprList(p.Aggregates)+"]")
	}
	if len(p.OrderBy) > 0 {
		var keys []string
		for _, o := range p.OrderBy {
			direction := " ASC"
			if o.Desc {
				direction = " DESC"
			}
			keys = append(keys, o.Expr.String()+direction)
		}
		line("Sort", strings.Join(keys, ", "))
	}
	var targets []string
	for _, t := range p.Targets {
		s := t.Expr.String()
		if t.Alias != "" {
			s += " AS " + t.Alias
		}
		targets = append(targets, s)
	}
	line("Project", strings.Join(targets, ", "))
	if p.Limit != nil {
		line("Limit", fmt.Sprint(*p.Limit))
	}
	return b.String()
}

func exprList(es []*sqlast.Expr) string {
	var items []string
	for _, e := range es {
		items = append(items, e.String())
	}
	return strings.Join(items, ", ")
}
