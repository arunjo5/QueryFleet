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
	"queryfleet/internal/storage"
)

// Tables maps SQL names to explicitly registered Parquet directories. SQL
// identifiers never become paths, even if a quoted name contains slashes.
type Tables map[string]string

// Plan binds against the first footer of each referenced table. Unrelated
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
	for _, t := range q.From {
		path, ok := tables[t.Name]
		if !ok {
			return nil, fmt.Errorf("unknown table %q", t.Name)
		}
		if catalog[t.Name] == nil {
			schema, err := storage.Inspect(ctx, path)
			if err != nil {
				return nil, fmt.Errorf("inspect %q: %w", t.Name, err)
			}
			catalog[t.Name] = schema
		}
	}
	logical, err := planner.Bind(q, catalog)
	if err != nil {
		return nil, err
	}
	return logical.Physical()
}

// ErrNotExecutable identifies valid plans requiring Stage 3 operators.
var ErrNotExecutable = errors.New("plan requires Stage 3 execution")

// Query returns a stream owned by the caller. Reject an unsupported plan in
// full before opening any data readers to avoid partial results.
func (tables Tables) Query(ctx context.Context, sql string) (operator.Operator, error) {
	plan, err := tables.Plan(ctx, sql)
	if err != nil {
		return nil, err
	}
	switch {
	case len(plan.Joins) > 0:
		return nil, fmt.Errorf("%w: HashJoin", ErrNotExecutable)
	case len(plan.GroupBy)+len(plan.Aggregates) > 0:
		return nil, fmt.Errorf("%w: HashAggregate", ErrNotExecutable)
	case len(plan.OrderBy) > 0:
		return nil, fmt.Errorf("%w: Sort", ErrNotExecutable)
	case plan.Limit != nil:
		return nil, fmt.Errorf("%w: Limit", ErrNotExecutable)
	}
	s := plan.First
	scan, err := storage.Open(ctx, tables[s.Table.Name], storage.Options{
		Columns: s.Columns, Prune: s.Range, Allocator: compute.GetAllocator(ctx),
	})
	if err != nil {
		return nil, err
	}
	var input operator.Operator = scan
	if s.Filter != nil {
		p, err := expression.Bind(s.Filter, scan.Schema())
		if err != nil {
			return nil, errors.Join(err, scan.Close())
		}
		input, err = operator.NewFilter(scan, mask(p))
		if err != nil {
			return nil, errors.Join(err, scan.Close())
		}
	}
	result, err := operator.NewCompute(input, plan.Targets, plan.Output)
	if err != nil {
		return nil, errors.Join(err, input.Close())
	}
	return result, nil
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
