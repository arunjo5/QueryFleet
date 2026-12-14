package operator

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"

	"queryfleet/internal/expression"
	"queryfleet/internal/row"
	"queryfleet/internal/sqlast"
)

// Aggregate describes one group accumulator. Only COUNT(*) has a nil Arg.
type Aggregate struct {
	Name   string
	Arg    *sqlast.Expr
	Output string
}

type boundAggregate struct {
	name        string
	arg         *expression.Program
	countColumn int
}

type hashAggregate struct {
	input          Operator
	schema         *arrow.Schema
	groups         []int
	calls          []boundAggregate
	chunks         []*aggregateChunk
	partial, final bool
}

// Store first-seen group keys directly in the output builders. A numeric
// group ID addresses the matching accumulators without retaining input rows.
const aggregateBatchSize = 4096

type aggregateChunk struct {
	out    *array.RecordBuilder
	states []accumulator // Group-major, then aggregate call order.
	rows   int
}

func NewHashAggregate(input Operator, groups []string, calls []Aggregate) (Operator, error) {
	a, err := bindAggregate(input, groups, calls)
	if err != nil {
		return nil, err
	}
	return a, nil
}

func bindAggregate(input Operator, groups []string, calls []Aggregate) (*hashAggregate, error) {
	if input == nil || len(groups)+len(calls) == 0 {
		return nil, errors.New("aggregate requires input and a group or aggregate")
	}
	a := &hashAggregate{input: input}
	var fields []arrow.Field
	for _, name := range groups {
		ids := input.Schema().FieldIndices(name)
		if len(ids) != 1 {
			return nil, fmt.Errorf("unknown or ambiguous group key %q", name)
		}
		f := input.Schema().Field(ids[0])
		if !row.Supported(f.Type) {
			return nil, fmt.Errorf("unsupported group type %s", f.Type)
		}
		fields = append(fields, f)
		a.groups = append(a.groups, ids[0])
	}
	for _, call := range calls {
		fn := boundAggregate{name: call.Name}
		var argType arrow.DataType
		if call.Arg != nil {
			p, err := expression.Bind(call.Arg, input.Schema())
			if err != nil {
				return nil, err
			}
			fn.arg, argType = p, p.Type()
		}
		t, err := AggregateType(call.Name, argType)
		if err != nil {
			return nil, err
		}
		fields = append(fields, arrow.Field{Name: call.Output, Type: t, Nullable: call.Name != "count"})
		a.calls = append(a.calls, fn)
	}
	a.schema = arrow.NewSchema(fields, nil)
	return a, nil
}

func (a *hashAggregate) Schema() *arrow.Schema { return a.schema }

func (a *hashAggregate) Next(ctx context.Context) (arrow.RecordBatch, error) {
	if a.input == nil && len(a.chunks) == 0 {
		return nil, io.EOF
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if a.input != nil {
		err := a.build(ctx)
		closeErr := a.input.Close()
		a.input = nil
		if err != nil || closeErr != nil {
			return nil, errors.Join(err, closeErr, a.Close())
		}
	}
	if len(a.chunks) == 0 {
		return nil, io.EOF
	}

	chunk := a.chunks[0]
	for i := range chunk.rows {
		for j, call := range a.calls {
			s := &chunk.states[i*len(a.calls)+j]
			if a.partial && call.name == "avg" {
				chunk.out.Field(call.countColumn).(*array.Int64Builder).Append(s.count)
				call.name = "sum"
			}
			if err := s.emit(call, chunk.out.Field(len(a.groups)+j)); err != nil {
				return nil, errors.Join(err, a.Close())
			}
		}
	}
	out := chunk.out.NewRecordBatch()
	chunk.release()
	a.chunks = a.chunks[1:]
	return out, nil
}

func (a *hashAggregate) build(ctx context.Context) error {
	// A global aggregate always returns one row, even on an empty stream.
	// With GROUP BY, only keys actually seen in the input produce rows.
	if len(a.groups) == 0 {
		if err := a.addGroup(ctx, nil, 0); err != nil {
			return err
		}
	}
	seen := make(map[string]int)
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		b, err := a.input.Next(ctx)
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		err = a.consume(ctx, b, seen)
		b.Release()
		if err != nil {
			return err
		}
	}
}

func (a *hashAggregate) consume(ctx context.Context, b arrow.RecordBatch, seen map[string]int) error {
	// Compute each row's destination once, regardless of how many SUMs,
	// AVGs and COUNTs the query evaluates on that group.
	ids := make([]int, b.NumRows())
	if len(a.groups) > 0 {
		keys := make([]arrow.Array, len(a.groups))
		for j, col := range a.groups {
			keys[j] = b.Column(col)
		}
		var buf []byte
		for i := range ids {
			// SQL forms one group for matching null keys.
			buf, _ = row.Key(buf[:0], keys, i)
			id, ok := seen[string(buf)]
			if !ok {
				id = len(seen)
				seen[string(buf)] = id
				if err := a.addGroup(ctx, keys, i); err != nil {
					return err
				}
			}
			ids[i] = id
		}
	}
	for j, fn := range a.calls {
		if err := ctx.Err(); err != nil {
			return err
		}
		var values arrow.Array
		if fn.arg != nil {
			col, err := fn.arg.Eval(ctx, b)
			if err != nil {
				return err
			}
			values = col
			defer col.Release()
		}
		var counts arrow.Array
		if a.final {
			switch fn.name {
			case "avg":
				counts = b.Column(fn.countColumn)
			case "count":
				counts = values
			}
		}
		for i, id := range ids {
			chunk := a.chunks[id/aggregateBatchSize]
			s := &chunk.states[(id%aggregateBatchSize)*len(a.calls)+j]
			if err := s.add(fn.name, values, counts, i); err != nil {
				return err
			}
		}
	}
	return nil
}

func (a *hashAggregate) addGroup(ctx context.Context, keys []arrow.Array, i int) error {
	if len(a.chunks) == 0 || a.chunks[len(a.chunks)-1].rows == aggregateBatchSize {
		out := array.NewRecordBuilder(compute.GetAllocator(ctx), a.schema)
		a.chunks = append(a.chunks, &aggregateChunk{out: out})
	}
	chunk := a.chunks[len(a.chunks)-1]
	for j, key := range keys {
		if err := row.Append(chunk.out.Field(j), key, i); err != nil {
			return err
		}
	}
	chunk.rows++
	chunk.states = append(chunk.states, make([]accumulator, len(a.calls))...)
	return nil
}

func (c *aggregateChunk) release() {
	c.out.Release()
	for i := range c.states {
		if best := c.states[i].best; best != nil {
			best.Release()
		}
	}
	c.states = nil
}

func (a *hashAggregate) Close() error {
	for _, chunk := range a.chunks {
		chunk.release()
	}
	a.chunks = nil
	if a.input == nil {
		return nil
	}
	input := a.input
	a.input = nil
	return input.Close()
}
