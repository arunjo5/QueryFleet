package operator

import (
	"context"
	"errors"
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
)

// Predicate borrows a batch and returns an owned boolean mask with one entry
// per input row. The filter releases the mask after consuming it.
type Predicate func(context.Context, arrow.RecordBatch) (*array.Boolean, error)

// NewFilter implements WHERE semantics. Only a valid true value passes.
func NewFilter(input Operator, pred Predicate) (Operator, error) {
	if input == nil || pred == nil {
		return nil, errors.New("filter: need an input and a predicate")
	}
	apply := func(ctx context.Context, in arrow.RecordBatch) (arrow.RecordBatch, error) {
		mask, err := pred(ctx, in)
		if mask != nil {
			defer mask.Release()
		}
		if err != nil {
			return nil, fmt.Errorf("filter: %w", err)
		}
		if mask == nil || int64(mask.Len()) != in.NumRows() {
			return nil, fmt.Errorf("filter: expected a mask of length %d", in.NumRows())
		}
		return selectRows(ctx, in, mask)
	}
	return &transform{input: input, schema: input.Schema(), apply: apply}, nil
}

func selectRows(ctx context.Context, in arrow.RecordBatch, mask *array.Boolean) (arrow.RecordBatch, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Build the row positions once. All columns must use the same selection,
	// including columns containing their own nulls.
	rows := array.NewInt64Builder(compute.GetAllocator(ctx))
	defer rows.Release()
	for i := 0; i < mask.Len(); i++ {
		if mask.IsValid(i) && mask.Value(i) {
			rows.Append(int64(i))
		}
	}
	switch rows.Len() {
	case 0:
		return nil, nil
	case mask.Len():
		in.Retain()
		return in, nil
	}

	indices := rows.NewArray()
	defer indices.Release()
	cols := make([]arrow.Array, in.NumCols())
	for i, col := range in.Columns() {
		// Arrow handles the physical gather for each type, including variable
		// width strings and decimals. The selection above preserves input order.
		out, err := compute.TakeArray(ctx, col, indices)
		if err != nil {
			return nil, fmt.Errorf("filter column %q: %w", in.ColumnName(i), err)
		}
		defer out.Release()
		cols[i] = out
	}
	return array.NewRecordBatch(in.Schema(), cols, int64(indices.Len())), nil
}
