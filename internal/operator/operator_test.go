package operator

import (
	"context"
	"errors"
	"io"
	"slices"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

// The source transfers one reference per call. Closing it releases any batches
// that a downstream operator hasn't requested yet.
type source struct {
	schema  *arrow.Schema
	batches []arrow.RecordBatch
	closes  int
}

func (s *source) Schema() *arrow.Schema { return s.schema }

func (s *source) Next(context.Context) (arrow.RecordBatch, error) {
	if len(s.batches) == 0 {
		return nil, io.EOF
	}
	batch := s.batches[0]
	s.batches = s.batches[1:]
	return batch, nil
}

func (s *source) Close() error {
	s.closes++
	for _, b := range s.batches {
		b.Release()
	}
	s.batches = nil
	return nil
}

func fixture(t *testing.T) (context.Context, *source) {
	t.Helper()
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { mem.AssertSize(t, 0) })
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "name", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)
	b := array.NewRecordBuilder(mem, schema)
	defer b.Release()
	b.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3, 4, 5, 6}, nil)
	b.Field(1).(*array.StringBuilder).AppendValues(
		[]string{"A", "B", "C", "D", "E", ""}, []bool{true, true, true, true, true, false})
	all := b.NewRecordBatch()
	defer all.Release()
	return compute.WithAllocator(t.Context(), mem), &source{
		schema:  schema,
		batches: []arrow.RecordBatch{all.NewSlice(0, 2), all.NewSlice(2, 6)},
	}
}

func TestProjectSharesArraysAndCascadesClose(t *testing.T) {
	ctx, src := fixture(t)
	first := src.batches[0]
	id, name := first.Column(0), first.Column(1)
	op, err := NewProject(src, []string{"name", "id", "name"})
	if err != nil {
		t.Fatal(err)
	}
	out, err := op.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Release()
	for range 2 {
		if err := op.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if src.closes != 1 {
		t.Fatalf("upstream closed %d times", src.closes)
	}
	if _, err := op.Next(ctx); err != io.EOF {
		t.Fatalf("after close: %v, want EOF", err)
	}
	if out.Column(0) != name || out.Column(1) != id || out.Column(2) != name {
		t.Fatal("expected the original arrays in requested order")
	}
	if !out.Schema().Equal(op.Schema()) || out.ColumnName(0) != "name" || out.NumRows() != 2 {
		t.Fatalf("bad projection: %v", out)
	}
}

func TestInvalidConstructorsLeaveInputOpen(t *testing.T) {
	_, src := fixture(t)
	for _, names := range [][]string{nil, {"unknown"}} {
		if _, err := NewProject(src, names); err == nil {
			t.Errorf("accepted projection %v", names)
		}
	}
	if _, err := NewFilter(src, nil); err == nil {
		t.Error("accepted nil predicate")
	}
	dup, err := NewProject(src, []string{"id", "id"})
	if err != nil {
		t.Fatal(err)
	}
	defer dup.Close()
	if _, err := NewProject(dup, []string{"id"}); err == nil {
		t.Error("accepted ambiguous column")
	}
	if src.closes != 0 || len(src.batches) != 2 {
		t.Fatal("constructor consumed or closed the input")
	}
}

func TestFilterSkipsEmptyBatchAndDropsNullMask(t *testing.T) {
	ctx, src := fixture(t)
	op, err := NewFilter(src, func(ctx context.Context, batch arrow.RecordBatch) (*array.Boolean, error) {
		mask := array.NewBooleanBuilder(compute.GetAllocator(ctx))
		defer mask.Release()
		for _, id := range batch.Column(0).(*array.Int64).Int64Values() {
			if id == 5 {
				mask.AppendNull()
			} else {
				mask.Append(id >= 4)
			}
		}
		return mask.NewBooleanArray(), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer op.Close()
	out, err := op.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Release()
	if ids := out.Column(0).(*array.Int64).Int64Values(); !slices.Equal(ids, []int64{4, 6}) {
		t.Fatalf("selected IDs %v, want [4 6]", ids)
	}
	if names := out.Column(1).(*array.String); names.Value(0) != "D" || !names.IsNull(1) {
		t.Fatalf("selected names %v, want [D null]", names)
	}
	if _, err := op.Next(ctx); err != io.EOF {
		t.Fatalf("after last batch: %v, want EOF", err)
	}
}

func TestFilterCancellationAndAllTrue(t *testing.T) {
	ctx, src := fixture(t)
	first := src.batches[0]
	op, err := NewFilter(src, func(ctx context.Context, batch arrow.RecordBatch) (*array.Boolean, error) {
		mask := array.NewBooleanBuilder(compute.GetAllocator(ctx))
		defer mask.Release()
		for range batch.NumRows() {
			mask.Append(true)
		}
		return mask.NewBooleanArray(), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer op.Close()
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := op.Next(cancelled); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled: %v", err)
	}
	out, err := op.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer out.Release()
	if out != first {
		t.Error("all-true filter should return the input batch")
	}
}

func TestFilterInvalidMaskAndPredicateError(t *testing.T) {
	failure := errors.New("predicate failed")
	for _, predErr := range []error{nil, failure} {
		ctx, src := fixture(t)
		op, err := NewFilter(src, func(ctx context.Context, _ arrow.RecordBatch) (*array.Boolean, error) {
			mask := array.NewBooleanBuilder(compute.GetAllocator(ctx))
			defer mask.Release()
			return mask.NewBooleanArray(), predErr
		})
		if err != nil {
			t.Fatal(err)
		}
		_, err = op.Next(ctx)
		op.Close()
		if err == nil || (predErr != nil && !errors.Is(err, predErr)) {
			t.Fatalf("predicate error %v, got %v", predErr, err)
		}
	}
}
