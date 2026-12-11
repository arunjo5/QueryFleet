package operator

import (
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"queryfleet/internal/sqlast"
)

func aggregateInput(t *testing.T, schema *arrow.Schema, batches ...string) (context.Context, *source) {
	t.Helper()
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { mem.AssertSize(t, 0) })
	in := &source{schema: schema}
	for _, data := range batches {
		b, _, err := array.RecordFromJSON(mem, schema, strings.NewReader(data))
		if err != nil {
			t.Fatal(err)
		}
		in.batches = append(in.batches, b)
	}
	return compute.WithAllocator(t.Context(), mem), in
}

func aggregateColumn(name string) *sqlast.Expr { return &sqlast.Expr{Op: "column", Text: name} }

func TestHashAggregateCompositeGroups(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "region", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "year", Type: arrow.PrimitiveTypes.Int32},
		{Name: "price", Type: &arrow.Decimal128Type{Precision: 15, Scale: 2}, Nullable: true},
		{Name: "label", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "shipped", Type: arrow.FixedWidthTypes.Date32, Nullable: true},
	}, nil)
	ctx, in := aggregateInput(t, schema,
		`[{"region":null,"year":1,"price":"1.10","label":"z","shipped":"1994-12-31"},
		  {"region":"","year":1,"price":null},{"region":null,"year":2,"price":"15.01"}]`,
		`[{"region":null,"year":1,"price":"2.20","label":"b","shipped":"1994-01-01"},
		  {"region":null,"year":1,"price":null,"label":"m"}]`)
	price := aggregateColumn("price")
	a, err := NewHashAggregate(in, []string{"region", "year"}, []Aggregate{
		{"count", nil, "n"}, {"count", price, "prices"}, {"sum", price, "total"}, {"avg", price, "mean"},
		{"min", aggregateColumn("label"), "first"}, {"max", aggregateColumn("shipped"), "last"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := a.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Release()
	if b.NumRows() != 3 || b.ColumnName(4) != "total" || !arrow.TypeEqual(b.Column(4).DataType(), &arrow.Decimal128Type{Precision: 38, Scale: 2}) {
		t.Fatalf("unexpected output: %v", b)
	}
	if !b.Column(0).IsNull(0) || b.Column(0).IsNull(1) || b.Column(1).ValueStr(2) != "2" {
		t.Fatal("null, empty and different second keys must remain distinct")
	}
	for i, want := range []string{"3", "2", "3.3", "1.65", "b", "1994-12-31"} {
		if got := b.Column(i + 2).ValueStr(0); got != want {
			t.Errorf("%s = %q, want %q", b.ColumnName(i+2), got, want)
		}
	}
	if b.Column(2).ValueStr(1) != "1" || b.Column(3).ValueStr(1) != "0" {
		t.Fatal("COUNT(*) and COUNT(column) must treat nulls differently")
	}
	for i := 4; i < int(b.NumCols()); i++ {
		if !b.Column(i).IsNull(1) {
			t.Errorf("all-null group produced %s", b.Column(i).ValueStr(1))
		}
	}
	if _, err := a.Next(ctx); err != io.EOF || in.closes != 1 {
		t.Fatalf("end: %v, closes: %d", err, in.closes)
	}
}

func TestHashAggregateEmptyInput(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}}, nil)
	id := aggregateColumn("id")
	for _, groups := range [][]string{nil, {"id"}} {
		ctx, in := aggregateInput(t, schema)
		op, err := NewHashAggregate(in, groups, []Aggregate{{"count", nil, "n"}, {"sum", id, "total"}, {"avg", id, "mean"}, {"min", id, "low"}, {"max", id, "high"}})
		if err != nil {
			t.Fatal(err)
		}
		defer op.Close()
		b, err := op.Next(ctx)
		if len(groups) > 0 {
			if b != nil || err != io.EOF {
				t.Fatalf("empty grouped aggregate: %v %v", b, err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		defer b.Release()
		if b.NumRows() != 1 || b.Column(0).ValueStr(0) != "0" {
			t.Fatal("global count on empty input should return one zero")
		}
		for _, col := range b.Columns()[1:] {
			if !col.IsNull(0) {
				t.Errorf("expected null, got %v", col)
			}
		}
	}
}

func TestHashAggregateBatchesAndCancellation(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(t.Context(), mem)
	schema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int32}}, nil)
	rb := array.NewRecordBuilder(mem, schema)
	defer rb.Release()
	ids := rb.Field(0).(*array.Int32Builder)
	for i := range aggregateBatchSize + 1 {
		ids.Append(int32(i))
	}
	ids.Append(0)
	in := &source{schema: schema, batches: []arrow.RecordBatch{rb.NewRecordBatch()}}
	a, err := NewHashAggregate(in, []string{"id"}, []Aggregate{{"count", nil, "n"}, {"sum", aggregateColumn("id"), "total"}})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := a.Next(cancelled); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	var sizes []int64
	for {
		b, err := a.Next(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		sizes = append(sizes, b.NumRows())
		if len(sizes) == 1 && b.Column(1).ValueStr(0) != "2" {
			t.Error("late key missed first output chunk")
		}
		if len(sizes) == 2 && b.Column(2).(*array.Int64).Value(0) != aggregateBatchSize {
			t.Error("wrong sum for first group of second chunk")
		}
		b.Release()
	}
	if !slices.Equal(sizes, []int64{aggregateBatchSize, 1}) {
		t.Error(sizes)
	}
}

func TestHashAggregateErrors(t *testing.T) {
	ctx, in := fixture(t)
	if _, err := NewHashAggregate(in, []string{"missing"}, nil); err == nil {
		t.Fatal("unknown group accepted")
	}
	for _, call := range []Aggregate{
		{"sum", nil, "s"}, {"sum", aggregateColumn("name"), "s"}, {"min", aggregateColumn("missing"), "m"},
		{"median", aggregateColumn("id"), "illegal"},
	} {
		if _, err := NewHashAggregate(in, nil, []Aggregate{call}); err == nil {
			t.Errorf("accepted %+v", call)
		}
	}
	if len(in.batches) != 2 || in.closes != 0 {
		t.Fatal("failed constructors took ownership")
	}
	// Overflow while emitting a later aggregate must release the MIN winner.
	expr := &sqlast.Expr{Op: "int", Text: "9223372036854775807"}
	op, err := NewHashAggregate(in, nil, []Aggregate{{"min", aggregateColumn("name"), "first"}, {"sum", expr, "total"}})
	if err != nil {
		t.Fatal(err)
	}
	defer op.Close()
	if _, err := op.Next(ctx); err == nil || !strings.Contains(err.Error(), "overflow") {
		t.Fatal(err)
	}
	if in.closes != 1 {
		t.Errorf("closed input %d times", in.closes)
	}
}

func TestHashAggregateExpressions(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "x", Type: arrow.PrimitiveTypes.Float32},
		{Name: "y", Type: arrow.PrimitiveTypes.Float64},
	}, nil)
	ctx, in := aggregateInput(t, schema, `[{"x":1.25,"y":2.5},{"x":4.75,"y":1.5}]`)
	null := &sqlast.Expr{Op: "null"}
	product := &sqlast.Expr{Op: "*", Args: []*sqlast.Expr{aggregateColumn("x"), aggregateColumn("y")}}
	a, err := NewHashAggregate(in, nil, []Aggregate{
		{"sum", aggregateColumn("x"), "total"}, {"avg", product, "mean"},
		{"count", null, "missing"}, {"sum", null, "unknown"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := a.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Release()
	if b.Column(0).(*array.Float64).Value(0) != 6 || b.Column(1).(*array.Float64).Value(0) != 5.125 ||
		b.Column(2).(*array.Int64).Value(0) != 0 || !b.Column(3).IsNull(0) {
		t.Error(b)
	}
}
