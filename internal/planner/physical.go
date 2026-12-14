package planner

import (
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"

	"queryfleet/internal/sqlast"
	"queryfleet/internal/storage"
)

// PhysicalPlan describes a left-deep join tree followed by the remaining
// relational operators in execution order. Empty slices omit an operator.
type PhysicalPlan struct {
	First               Scan
	Joins               []HashJoin
	Residual            *sqlast.Expr
	GroupBy, Aggregates []*sqlast.Expr
	OrderBy             []sqlast.Order
	Targets             []sqlast.Target
	Limit               *int64
	Output              *arrow.Schema
}

type Scan struct {
	Layout  storage.Layout
	Table   sqlast.Table
	Columns []string
	Range   *storage.Range
	Filter  *sqlast.Expr
}

type HashJoin struct {
	Right     Scan
	Keys      []JoinKey
	BuildLeft bool
}

type JoinKey struct{ Left, Right *sqlast.Expr }

func (p *LogicalPlan) Physical() (*PhysicalPlan, error) {
	q := p.Query
	plan := &PhysicalPlan{
		GroupBy: q.GroupBy, Aggregates: p.aggregates, OrderBy: q.OrderBy,
		Targets: q.Targets, Limit: q.Limit, Output: p.Output,
	}
	scans := make(map[string]*Scan)
	for _, t := range q.From {
		scans[t.Binding()] = &Scan{Table: t}
	}

	// Split AND only. Moving a single arm of OR below a join could lose rows.
	var keys []JoinKey
	for _, e := range conjuncts(q.Where) {
		tables := make(map[string]bool)
		e.Walk(func(n *sqlast.Expr) {
			if n.Op == "column" {
				tables[n.Table] = true
			}
		})
		switch {
		case len(tables) == 0:
			s := scans[q.From[0].Binding()]
			s.Filter = and(s.Filter, e)
		case len(tables) == 1:
			for name := range tables {
				scans[name].Filter = and(scans[name].Filter, e)
			}
		case e.Op == "=" && e.Args[0].Op == "column" && e.Args[1].Op == "column":
			keys = append(keys, JoinKey{e.Args[0], e.Args[1]})
		default:
			plan.Residual = and(plan.Residual, e)
		}
	}
	for name, scan := range scans {
		scan.Columns = p.required(name)
		scan.Range = scanRange(scan.Filter, p.tables[name])
	}

	// Prefer FROM order, but skip a table until at least one key connects
	// it to the current tree. Collect every connecting key (Q5 needs two).
	first := q.From[0].Binding()
	plan.First = *scans[first]
	used := map[string]bool{first: true}
	for len(used) < len(scans) {
		var next string
		var matching []JoinKey
		for _, t := range q.From {
			name := t.Binding()
			if used[name] {
				continue
			}
			for _, k := range keys {
				switch {
				case used[k.Left.Table] && k.Right.Table == name:
					matching = append(matching, k)
				case used[k.Right.Table] && k.Left.Table == name:
					matching = append(matching, JoinKey{k.Right, k.Left})
				}
			}
			if len(matching) > 0 {
				next = name
				break
			}
		}
		if next == "" {
			return nil, fmt.Errorf("each joined table requires an inner equality key")
		}
		plan.Joins = append(plan.Joins, HashJoin{Right: *scans[next], Keys: matching})
		used[next] = true
	}
	return plan, nil
}

func (p *LogicalPlan) required(table string) []string {
	needed := make(map[string]bool)
	mark := func(e *sqlast.Expr) {
		if e.Op == "column" && e.Table == table {
			needed[e.Text] = true
		}
	}
	for _, t := range p.Query.Targets {
		t.Expr.Walk(mark)
	}
	p.Query.Where.Walk(mark)
	for _, e := range p.Query.GroupBy {
		e.Walk(mark)
	}
	for _, o := range p.Query.OrderBy {
		o.Expr.Walk(mark)
	}
	var names []string
	for _, f := range p.tables[table].Fields() {
		if needed[f.Name] {
			names = append(names, f.Name)
		}
	}
	// A literal projection or COUNT(*) still needs a source of row counts.
	if len(names) == 0 {
		names = append(names, p.tables[table].Field(0).Name)
	}
	return names
}

func and(a, b *sqlast.Expr) *sqlast.Expr {
	if a == nil {
		return b
	}
	return &sqlast.Expr{Op: "and", Args: []*sqlast.Expr{a, b}}
}

func conjuncts(e *sqlast.Expr) []*sqlast.Expr {
	if e == nil {
		return nil
	}
	if e.Op != "and" {
		return []*sqlast.Expr{e}
	}
	return append(conjuncts(e.Args[0]), conjuncts(e.Args[1])...)
}

// SetLayouts uses row counts from Parquet footers as a memory heuristic.
// For a key-to-foreign-key join the larger input approximates the size of
// the result. Selectivity or duplicate keys can change that estimate, but
// flipping build and probe never changes the output schema or multiplicity.
func (p *PhysicalPlan) SetLayouts(layouts map[string]storage.Layout) {
	p.First.Layout = layouts[p.First.Table.Name]
	left := p.First.Layout.Rows
	for i, j := range p.Joins {
		p.Joins[i].Right.Layout = layouts[j.Right.Table.Name]
		right := p.Joins[i].Right.Layout.Rows
		p.Joins[i].BuildLeft = left < right
		left = max(left, right)
	}
}
