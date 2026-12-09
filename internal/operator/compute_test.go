package operator

import (
	"slices"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"

	"queryfleet/internal/sqlast"
)

func TestComputeProjectsAliasesAndArithmetic(t *testing.T) {
	ctx, src := fixture(t)
	name := src.batches[0].Column(1)
	targets := []sqlast.Target{
		{Alias: "label", Expr: &sqlast.Expr{Op: "column", Text: "name"}},
		{Alias: "double_id", Expr: &sqlast.Expr{Op: "*", Args: []*sqlast.Expr{
			{Op: "column", Text: "id"}, {Op: "int", Text: "2"},
		}}},
	}
	output := arrow.NewSchema([]arrow.Field{
		{Name: "label", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "double_id", Type: arrow.PrimitiveTypes.Int64},
	}, nil)
	op, err := NewCompute(src, targets, output)
	if err != nil {
		t.Fatal(err)
	}
	defer op.Close()
	b, err := op.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Release()
	if !b.Schema().Equal(output) || b.Column(0) != name {
		t.Error("alias should retain the input array under its new name")
	}
	if got := b.Column(1).(*array.Int64).Int64Values(); !slices.Equal(got, []int64{2, 4}) {
		t.Errorf("double_id = %v", got)
	}
}

func TestComputeReleasesPartialOutputOnError(t *testing.T) {
	// The fixture's checked allocator catches leaks from both the completed
	// first column and the partial second column when row two divides by zero.
	ctx, src := fixture(t)
	id := &sqlast.Expr{Op: "column", Text: "id"}
	two := &sqlast.Expr{Op: "int", Text: "2"}
	sub := &sqlast.Expr{Op: "-", Args: []*sqlast.Expr{id, two}}
	targets := []sqlast.Target{
		{Expr: sub},
		{Expr: &sqlast.Expr{Op: "/", Args: []*sqlast.Expr{id, sub}}},
	}
	output := arrow.NewSchema([]arrow.Field{
		{Name: "delta", Type: arrow.PrimitiveTypes.Int64},
		{Name: "ratio", Type: arrow.PrimitiveTypes.Float64},
	}, nil)
	op, err := NewCompute(src, targets, output)
	if err != nil {
		t.Fatal(err)
	}
	defer op.Close()
	if b, err := op.Next(ctx); b != nil || err == nil || !strings.Contains(err.Error(), "ratio") {
		t.Fatalf("expected an error for ratio and no batch, got %v, %v", b, err)
	}
}
