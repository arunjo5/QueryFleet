package operator

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"

	"queryfleet/internal/expression"
	"queryfleet/internal/row"
	"queryfleet/internal/sqlast"
)

type sortKey struct {
	program *expression.Program
	desc    bool
}

type sortRow struct{ batch, index int }

type sorter struct {
	input   Operator
	schema  *arrow.Schema
	keys    []sortKey
	ready   bool
	batches []arrow.RecordBatch
	rows    []sortRow
}

// NewSort creates a stable, in-memory ORDER BY. It sorts positions rather
// than moving variable-width values on every comparison.
func NewSort(input Operator, order []sqlast.Order) (Operator, error) {
	if input == nil || len(order) == 0 {
		return nil, fmt.Errorf("sort requires an input and at least one key")
	}
	s := &sorter{input: input, schema: input.Schema()}
	for _, o := range order {
		p, err := expression.Bind(o.Expr, s.schema)
		if err != nil {
			return nil, fmt.Errorf("sort key: %w", err)
		}
		if !row.Supported(p.Type()) {
			return nil, fmt.Errorf("unsupported sort key type %s", p.Type())
		}
		s.keys = append(s.keys, sortKey{program: p, desc: o.Desc})
	}
	return s, nil
}

func (s *sorter) Schema() *arrow.Schema { return s.schema }

func (s *sorter) prepare(ctx context.Context) error {
	// Evaluate each sort expression once per batch. Only the original
	// batches and their sorted positions are needed while emitting rows.
	var keys [][]arrow.Array
	defer func() {
		for _, batch := range keys {
			for _, col := range batch {
				col.Release()
			}
		}
	}()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		b, err := s.input.Next(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		batch := len(s.batches)
		s.batches = append(s.batches, b)
		keys = append(keys, nil)
		for _, key := range s.keys {
			col, err := key.program.Eval(ctx, b)
			if err != nil {
				return fmt.Errorf("sort key: %w", err)
			}
			keys[batch] = append(keys[batch], col)
		}
		for i := range int(b.NumRows()) {
			s.rows = append(s.rows, sortRow{batch, i})
		}
	}
	slices.SortStableFunc(s.rows, func(a, b sortRow) int {
		for k, key := range s.keys {
			// An untyped NULL key has no validity bitmap and all rows tie.
			if key.program.Type().ID() == arrow.NULL {
				continue
			}
			x, y := keys[a.batch][k], keys[b.batch][k]
			// DuckDB's default is NULLS LAST in both directions. Apply
			// DESC only to the comparison between two non-null values.
			xNull, yNull := x.IsNull(a.index), y.IsNull(b.index)
			if xNull || yNull {
				if xNull == yNull {
					continue
				}
				if xNull {
					return 1
				}
				return -1
			}
			cmp := row.Compare(x, a.index, y, b.index)
			if cmp != 0 {
				if key.desc {
					return -cmp
				}
				return cmp
			}
		}
		return 0
	})
	return ctx.Err()
}

func (s *sorter) Next(ctx context.Context) (arrow.RecordBatch, error) {
	if s.input == nil {
		return nil, io.EOF
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !s.ready {
		if err := s.prepare(ctx); err != nil {
			return nil, errors.Join(err, s.Close())
		}
		s.ready = true
	}
	if len(s.rows) == 0 {
		return nil, io.EOF
	}
	n := min(len(s.rows), 4096)
	out := array.NewRecordBuilder(compute.GetAllocator(ctx), s.schema)
	defer out.Release()
	out.Reserve(n)
	for _, ref := range s.rows[:n] {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		for j, col := range s.batches[ref.batch].Columns() {
			if err := row.Append(out.Field(j), col, ref.index); err != nil {
				return nil, err
			}
		}
	}
	s.rows = s.rows[n:]
	return out.NewRecordBatch(), nil
}

func (s *sorter) Close() error {
	if s.input == nil {
		return nil
	}
	for _, b := range s.batches {
		b.Release()
	}
	s.batches = nil
	s.rows = nil
	in := s.input
	s.input = nil
	return in.Close()
}
