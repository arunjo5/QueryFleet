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

	"queryfleet/internal/sqlast"
)

func TestSortOrderAcrossBatches(t *testing.T) {
	id := &sqlast.Expr{Op: "column", Text: "id"}
	name := &sqlast.Expr{Op: "column", Text: "name"}
	// The first three rows span both source batches. Equal keys retain
	// their original order unless a secondary key breaks the tie.
	group := &sqlast.Expr{Op: "<", Args: []*sqlast.Expr{id, {Op: "int", Text: "4"}}}
	for _, tc := range []struct {
		order []sqlast.Order
		want  []int64
	}{
		{[]sqlast.Order{{Expr: group}}, []int64{4, 5, 6, 1, 2, 3}},
		{[]sqlast.Order{{Expr: group}, {Expr: name, Desc: true}}, []int64{5, 4, 6, 3, 2, 1}},
		{[]sqlast.Order{{Expr: name}}, []int64{1, 2, 3, 4, 5, 6}},
		{[]sqlast.Order{{Expr: &sqlast.Expr{Op: "null"}}, {Expr: name, Desc: true}}, []int64{5, 4, 3, 2, 1, 6}},
	} {
		ctx, src := fixture(t)
		op, err := NewSort(src, tc.order)
		if err != nil {
			t.Fatal(err)
		}
		b, err := op.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := op.Next(ctx); err != io.EOF {
			t.Errorf("after sort: %v", err)
		}
		op.Close()
		op.Close()
		if got := b.Column(0).(*array.Int64).Int64Values(); !slices.Equal(got, tc.want) {
			t.Errorf("got %v, want %v", got, tc.want)
		}
		if !b.Column(1).IsNull(slices.Index(tc.want, 6)) || op.Schema() != src.schema || src.closes != 1 {
			t.Error("sort lost null, schema or ownership")
		}
		b.Release()
	}
}

func TestSortBoundedOutput(t *testing.T) {
	ctx, src := fixture(t)
	for _, b := range src.batches {
		b.Release()
	}
	r := array.NewRecordBuilder(compute.GetAllocator(ctx), src.schema)
	defer r.Release()
	for i := range 4100 {
		r.Field(0).(*array.Int64Builder).Append(int64(i))
		r.Field(1).AppendNull()
	}
	src.batches = []arrow.RecordBatch{r.NewRecordBatch()}
	op, err := NewSort(src, []sqlast.Order{{Expr: &sqlast.Expr{Op: "column", Text: "id"}, Desc: true}})
	if err != nil {
		t.Fatal(err)
	}
	defer op.Close()
	next := int64(4099)
	for {
		b, err := op.Next(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if b.NumRows() == 0 || b.NumRows() > 4096 {
			t.Errorf("batch size %d", b.NumRows())
		}
		for _, id := range b.Column(0).(*array.Int64).Int64Values() {
			if id != next {
				t.Fatalf("got %d, want %d", id, next)
			}
			next--
		}
		b.Release()
	}
	if next != -1 {
		t.Fatalf("missing rows after %d", next)
	}
}

func TestSortFailureAndCancellation(t *testing.T) {
	ctx, src := fixture(t)
	if _, err := NewSort(src, nil); err == nil {
		t.Fatal("empty ORDER BY accepted")
	}
	if _, err := NewSort(src, []sqlast.Order{{Expr: &sqlast.Expr{Op: "column", Text: "missing"}}}); err == nil {
		t.Fatal("unknown key accepted")
	}
	id := &sqlast.Expr{Op: "column", Text: "id"}
	n := &sqlast.Expr{Op: "int", Text: "4"}
	// Fail while computing the second key of the second batch.
	div := &sqlast.Expr{Op: "/", Args: []*sqlast.Expr{id, {Op: "-", Args: []*sqlast.Expr{id, n}}}}
	op, err := NewSort(src, []sqlast.Order{{Expr: id}, {Expr: div}})
	if err != nil {
		t.Fatal(err)
	}
	defer op.Close()
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := op.Next(cancelled); !errors.Is(err, context.Canceled) || len(src.batches) != 2 {
		t.Fatal("cancelled sort read data")
	}
	if _, err := op.Next(ctx); err == nil || err == io.EOF {
		t.Fatalf("missing key evaluation error: %v", err)
	}
	if _, err := op.Next(ctx); err != io.EOF {
		t.Fatalf("failed sort returned partial data: %v", err)
	}
}
