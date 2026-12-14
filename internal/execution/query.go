// Package execution connects a local SQL plan to streaming Arrow operators.
package execution

import (
	"context"
	"errors"
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"

	"queryfleet/internal/expression"
	"queryfleet/internal/operator"
	"queryfleet/internal/parser"
	"queryfleet/internal/planner"
	"queryfleet/internal/sqlast"
	"queryfleet/internal/storage"
)

// Tables maps SQL names to explicitly registered Parquet directories. SQL
// identifiers never become paths, even if a quoted name contains slashes.
type Tables map[string]string

// Plan reads the schemas and row counts of referenced tables from their footers. Unrelated
// tables are never opened and multiple aliases share the same catalog entry.
func (tables Tables) Plan(ctx context.Context, sql string) (*planner.PhysicalPlan, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	q, err := parser.Parse(sql)
	if err != nil {
		return nil, err
	}
	catalog := make(planner.Catalog)
	layouts := make(map[string]storage.Layout)
	for _, t := range q.From {
		path, ok := tables[t.Name]
		if !ok {
			return nil, fmt.Errorf("unknown table %q", t.Name)
		}
		if catalog[t.Name] == nil {
			schema, layout, err := storage.InspectLayout(ctx, path)
			if err != nil {
				return nil, fmt.Errorf("inspect %q: %w", t.Name, err)
			}
			catalog[t.Name] = schema
			layouts[t.Name] = layout
		}
	}
	logical, err := planner.Bind(q, catalog)
	if err != nil {
		return nil, err
	}
	plan, err := logical.Physical()
	if err != nil {
		return nil, err
	}
	plan.SetLayouts(layouts)
	return plan, nil
}

// Query returns a stream owned by the caller. Construction opens readers,
// but no operator pulls its first batch until the caller invokes Next.
func (tables Tables) Query(ctx context.Context, sql string) (operator.Operator, error) {
	plan, err := tables.Plan(ctx, sql)
	if err != nil {
		return nil, err
	}
	return tables.Execute(ctx, plan)
}

// Execute opens a bound physical plan without parsing or replanning SQL.
func (tables Tables) Execute(ctx context.Context, plan *planner.PhysicalPlan) (operator.Operator, error) {
	if plan == nil || plan.Output == nil {
		return nil, errors.New("missing physical plan or output schema")
	}
	input, err := tables.Scan(ctx, plan.First, nil)
	if err != nil {
		return nil, err
	}
	for _, join := range plan.Joins {
		right, err := tables.Scan(ctx, join.Right, nil)
		if err != nil {
			return nil, errors.Join(err, input.Close())
		}
		input, err = Join(input, right, join)
		if err != nil {
			return nil, err
		}
	}
	input, err = Reduce(input, plan, Complete)
	if err != nil {
		return nil, err
	}
	return Output(input, plan)
}

func Join(left, right operator.Operator, join planner.HashJoin) (operator.Operator, error) {
	var lk, rk []string
	for _, key := range join.Keys {
		lk = append(lk, ColumnName(key.Left))
		rk = append(rk, ColumnName(key.Right))
	}
	next, err := operator.NewHashJoin(left, right, lk, rk, join.BuildLeft)
	if err != nil {
		return nil, errors.Join(err, left.Close(), right.Close())
	}
	return next, nil
}

func (tables Tables) Scan(ctx context.Context, s planner.Scan, part *storage.Partition) (operator.Operator, error) {
	dir, ok := tables[s.Table.Name]
	if !ok {
		return nil, fmt.Errorf("unknown table %q", s.Table.Name)
	}
	scan, err := storage.Open(ctx, dir, storage.Options{
		Columns: s.Columns, Prune: s.Range, Partition: part, Allocator: compute.GetAllocator(ctx),
	})
	if err != nil {
		return nil, err
	}
	var input operator.Operator = scan
	if s.Filter != nil {
		input, err = filter(scan, s.Filter)
		if err != nil {
			return nil, errors.Join(err, scan.Close())
		}
	}
	// Qualify fields after filtering on the original physical names. This is
	// a zero-copy projection, even for two aliases of the same Parquet table.
	fields := input.Schema().Fields()
	targets := make([]sqlast.Target, len(fields))
	for i, f := range fields {
		col := &sqlast.Expr{Op: "column", Table: s.Table.Binding(), Text: f.Name}
		fields[i].Name = ColumnName(col)
		targets[i] = sqlast.Target{Expr: col}
	}
	out, err := operator.NewCompute(input, targets, arrow.NewSchema(fields, nil))
	if err != nil {
		return nil, errors.Join(err, input.Close())
	}
	return out, nil
}

func filter(input operator.Operator, e *sqlast.Expr) (operator.Operator, error) {
	p, err := expression.Bind(e, input.Schema())
	if err != nil {
		return nil, err
	}
	return operator.NewFilter(input, mask(p))
}

// A bare WHERE NULL has Arrow's untyped Null type. SQL treats the predicate
// as unknown on every row, which the ordinary filter drops.
func mask(p *expression.Program) operator.Predicate {
	return func(ctx context.Context, b arrow.RecordBatch) (*array.Boolean, error) {
		if p.Type().ID() == arrow.NULL {
			return array.MakeArrayOfNull(compute.GetAllocator(ctx), arrow.FixedWidthTypes.Boolean, int(b.NumRows())).(*array.Boolean), nil
		}
		values, err := p.Eval(ctx, b)
		if err != nil {
			return nil, err
		}
		bools, ok := values.(*array.Boolean)
		if !ok {
			values.Release()
			return nil, fmt.Errorf("expected a boolean predicate, got %s", p.Type())
		}
		return bools, nil
	}
}
