// Package planner binds SELECT statements to Arrow schemas and chooses local
// physical operators. Catalog keys are SQL table names, never filesystem paths.
package planner

import (
	"fmt"
	"strconv"

	"github.com/apache/arrow-go/v18/arrow"

	"queryfleet/internal/parser"
	"queryfleet/internal/sqlast"
)

type Catalog map[string]*arrow.Schema

// LogicalPlan contains a resolved relational query, independent of file layout.
// Column references use table bindings (aliases when present).
type LogicalPlan struct {
	Query      *sqlast.Select
	Output     *arrow.Schema
	tables     Catalog
	aggregates []*sqlast.Expr
}

func PlanSQL(sql string, catalog Catalog) (*PhysicalPlan, error) {
	q, err := parser.Parse(sql)
	if err != nil {
		return nil, err
	}
	logical, err := Bind(q, catalog)
	if err != nil {
		return nil, err
	}
	return logical.Physical()
}

// Bind takes ownership of a parsed query. It expands stars and resolves names
// before deciding which columns must be present in each physical scan.
func Bind(q *sqlast.Select, catalog Catalog) (*LogicalPlan, error) {
	if q == nil || len(q.From) == 0 || len(q.Targets) == 0 {
		return nil, fmt.Errorf("expected SELECT targets and a source table")
	}
	p := &LogicalPlan{Query: q, tables: make(Catalog)}
	for _, t := range q.From {
		schema := catalog[t.Name]
		if schema == nil || schema.NumFields() == 0 {
			return nil, fmt.Errorf("unknown or empty table %q", t.Name)
		}
		if p.tables[t.Binding()] != nil {
			return nil, fmt.Errorf("duplicate table binding %q", t.Binding())
		}
		p.tables[t.Binding()] = schema
	}
	if err := p.expandStars(); err != nil {
		return nil, err
	}
	if err := p.checkPredicate(q.Where); err != nil {
		return nil, fmt.Errorf("WHERE: %w", err)
	}
	// Once each inner join's names are resolved within its two inputs, ON
	// and WHERE are equivalent conjunctions for physical planning.
	for _, join := range q.Joins {
		scope := LogicalPlan{Query: &sqlast.Select{From: join.Tables}, tables: p.tables}
		if err := scope.checkPredicate(join.On); err != nil {
			return nil, fmt.Errorf("JOIN ON: %w", err)
		}
		q.Where = and(q.Where, join.On)
	}
	q.Joins = nil

	var grouped map[column]bool
	hasAggregate := false
	findAggregate := func(e *sqlast.Expr) {
		if e.Op == "aggregate" {
			hasAggregate = true
		}
	}
	for _, t := range q.Targets {
		t.Expr.Walk(findAggregate)
	}
	for _, o := range q.OrderBy {
		o.Expr.Walk(findAggregate)
	}
	if len(q.GroupBy) > 0 || hasAggregate {
		grouped = make(map[column]bool)
		for _, key := range q.GroupBy {
			if key.Op != "column" {
				return nil, fmt.Errorf("GROUP BY requires column names")
			}
			if _, err := p.resolve(key); err != nil {
				return nil, err
			}
			grouped[column{key.Table, key.Text}] = true
		}
	}

	fields := make([]arrow.Field, len(q.Targets))
	for i, t := range q.Targets {
		typ, err := p.check(t.Expr, true, grouped)
		if err != nil {
			return nil, fmt.Errorf("SELECT item %d: %w", i+1, err)
		}
		name := t.Alias
		if name == "" {
			switch t.Expr.Op {
			case "column", "aggregate":
				name = t.Expr.Text
			default:
				name = fmt.Sprintf("expr%d", i+1)
			}
		}
		fields[i] = arrow.Field{Name: name, Type: typ, Nullable: true}
	}
	p.Output = arrow.NewSchema(fields, nil)
	for i, order := range q.OrderBy {
		// SQL gives a bare output alias precedence over an input column.
		// Sort the resolved expression before projection so hidden keys work.
		target, err := orderTarget(order.Expr, q.Targets)
		if err != nil {
			return nil, err
		}
		if target != nil {
			q.OrderBy[i].Expr = target
			continue
		}
		if _, err := p.check(order.Expr, true, grouped); err != nil {
			return nil, fmt.Errorf("ORDER BY: %w", err)
		}
	}
	return p, nil
}

func orderTarget(key *sqlast.Expr, targets []sqlast.Target) (*sqlast.Expr, error) {
	if key.Op == "int" {
		i, err := strconv.Atoi(key.Text)
		if err != nil || i < 1 || i > len(targets) {
			return nil, fmt.Errorf("ORDER BY position %s out of range", key.Text)
		}
		return targets[i-1].Expr, nil
	}
	var found *sqlast.Expr
	if key.Op == "column" && key.Table == "" {
		for _, t := range targets {
			name := t.Alias
			if name == "" && (t.Expr.Op == "column" || t.Expr.Op == "aggregate") {
				name = t.Expr.Text
			}
			if name == key.Text {
				if found != nil {
					return nil, fmt.Errorf("ambiguous ORDER BY alias %q", key.Text)
				}
				found = t.Expr
			}
		}
	}
	return found, nil
}

func (p *LogicalPlan) expandStars() error {
	var expanded []sqlast.Target
	for _, target := range p.Query.Targets {
		e := target.Expr
		if e.Op != "star" {
			expanded = append(expanded, target)
			continue
		}
		if target.Alias != "" {
			return fmt.Errorf("cannot alias a star")
		}
		if e.Table != "" && p.tables[e.Table] == nil {
			return fmt.Errorf("unknown table %q", e.Table)
		}
		for _, table := range p.Query.From {
			name := table.Binding()
			if e.Table != "" && e.Table != name {
				continue
			}
			for _, f := range p.tables[name].Fields() {
				col := &sqlast.Expr{Op: "column", Table: name, Text: f.Name}
				expanded = append(expanded, sqlast.Target{Expr: col})
			}
		}
	}
	p.Query.Targets = expanded
	return nil
}

type column struct{ table, name string }

func (p *LogicalPlan) resolve(e *sqlast.Expr) (arrow.DataType, error) {
	var typ arrow.DataType
	var binding string
	for _, t := range p.Query.From {
		name := t.Binding()
		if e.Table != "" && name != e.Table {
			continue
		}
		s := p.tables[name]
		for _, i := range s.FieldIndices(e.Text) {
			if typ != nil {
				return nil, fmt.Errorf("ambiguous column %q", e.Text)
			}
			typ, binding = s.Field(i).Type, name
		}
	}
	if typ == nil {
		return nil, fmt.Errorf("unknown column %s", e)
	}
	e.Table = binding
	return typ, nil
}
