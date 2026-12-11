package operator

import (
	"context"
	"fmt"
	"io"

	"github.com/apache/arrow-go/v18/arrow"
)

type limit struct {
	input     Operator
	schema    *arrow.Schema
	remaining int64
}

// NewLimit stops pulling as soon as the requested number of rows is reached.
// LIMIT 0 never starts the input, even if it is a blocking operator.
func NewLimit(input Operator, n int64) (Operator, error) {
	if input == nil || n < 0 {
		return nil, fmt.Errorf("limit requires an input and a nonnegative row count")
	}
	return &limit{input: input, schema: input.Schema(), remaining: n}, nil
}

func (l *limit) Schema() *arrow.Schema { return l.schema }

func (l *limit) Next(ctx context.Context) (arrow.RecordBatch, error) {
	if l.input == nil || l.remaining == 0 {
		return nil, io.EOF
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b, err := l.input.Next(ctx)
	if err != nil {
		return nil, err
	}
	if b.NumRows() > l.remaining {
		// Arrow slices retain the underlying buffers, so the input batch
		// can be released immediately without copying its prefix.
		prefix := b.NewSlice(0, l.remaining)
		b.Release()
		b = prefix
	}
	l.remaining -= b.NumRows()
	return b, nil
}

func (l *limit) Close() error {
	if l.input == nil {
		return nil
	}
	in := l.input
	l.input = nil
	return in.Close()
}
