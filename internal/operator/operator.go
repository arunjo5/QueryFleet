// Package operator implements pull-based execution over Arrow record batches.
package operator

import (
	"context"
	"io"

	"github.com/apache/arrow-go/v18/arrow"
)

// Operator is consumed by a single caller. Each successful Next transfers one
// reference to the caller, who must Release it. Next returns io.EOF at the end
// or after Close. Always Close the outermost operator, even on early exit.
// Constructors take ownership of their input only when they succeed.
type Operator interface {
	Schema() *arrow.Schema
	Next(context.Context) (arrow.RecordBatch, error)
	Close() error
}

// Both project and filter borrow one batch and produce at most one owned
// batch. A nil result without an error means no rows survived this batch.
type transform struct {
	input  Operator
	schema *arrow.Schema
	apply  func(context.Context, arrow.RecordBatch) (arrow.RecordBatch, error)
}

func (op *transform) Schema() *arrow.Schema { return op.schema }

func (op *transform) Next(ctx context.Context) (arrow.RecordBatch, error) {
	for op.input != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		in, err := op.input.Next(ctx)
		if err != nil {
			return nil, err
		}
		out, err := op.apply(ctx, in)
		in.Release()
		if err != nil || out != nil {
			return out, err
		}
	}
	return nil, io.EOF
}

func (op *transform) Close() error {
	if op.input == nil {
		return nil
	}
	in := op.input
	op.input = nil
	return in.Close()
}
