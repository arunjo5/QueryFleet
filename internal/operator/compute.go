package operator

import (
	"context"
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"

	"queryfleet/internal/expression"
	"queryfleet/internal/sqlast"
)

// NewCompute projects named SQL expressions. Plain column programs retain
// the original arrays, even for aliases and repeated output columns.
func NewCompute(input Operator, targets []sqlast.Target, output *arrow.Schema) (Operator, error) {
	if input == nil || output == nil || len(targets) == 0 || len(targets) != output.NumFields() {
		return nil, fmt.Errorf("compute requires one target per output column")
	}
	programs := make([]*expression.Program, len(targets))
	for i, t := range targets {
		p, err := expression.Bind(t.Expr, input.Schema())
		if err != nil {
			return nil, err
		}
		if !arrow.TypeEqual(output.Field(i).Type, p.Type()) {
			return nil, fmt.Errorf("type of %q changed after planning", output.Field(i).Name)
		}
		programs[i] = p
	}
	apply := func(ctx context.Context, b arrow.RecordBatch) (arrow.RecordBatch, error) {
		cols := make([]arrow.Array, len(programs))
		for i, p := range programs {
			col, err := p.Eval(ctx, b)
			if err != nil {
				return nil, fmt.Errorf("compute %q: %w", output.Field(i).Name, err)
			}
			// NewRecordBatch retains successful results. Also release preceding
			// columns if a later expression fails partway through the batch.
			defer col.Release()
			cols[i] = col
		}
		return array.NewRecordBatch(output, cols, b.NumRows()), nil
	}
	return &transform{input: input, schema: output, apply: apply}, nil
}
