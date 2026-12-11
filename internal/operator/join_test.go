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
)

func joinSource(t *testing.T, mem memory.Allocator, keyType arrow.DataType, groups ...string) *source {
	t.Helper()
	s := &source{schema: arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: keyType, Nullable: true},
		{Name: "region", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "label", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil)}
	for _, group := range groups {
		b, _, err := array.RecordFromJSON(mem, s.schema, strings.NewReader(group))
		if err != nil {
			t.Fatal(err)
		}
		s.batches = append(s.batches, b)
	}
	return s
}

func TestHashJoinComposite(t *testing.T) {
	for _, buildLeft := range []bool{false, true} {
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		ctx := compute.WithAllocator(t.Context(), mem)
		l := joinSource(t, mem, arrow.PrimitiveTypes.Int64,
			`[{"id":-1,"region":"N","label":"a"},{"id":-1,"region":"S","label":"skip"},{"region":"N"}]`,
			`[{"id":-1,"region":"N","label":"b"},{"id":5},{"id":6,"region":"S"}]`)
		r := joinSource(t, mem, arrow.PrimitiveTypes.Int32,
			`[{"id":-1,"region":"N","label":"c"},{"region":"N"},{"id":5}]`,
			`[{"id":-1,"region":"N","label":"d"},{"id":6,"region":"S","label":"e"}]`)
		keys := []string{"id", "region"}
		op, err := NewHashJoin(l, r, keys, keys, buildLeft)
		if err != nil {
			t.Fatal(err)
		}
		b, err := op.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if b.NumCols() != 6 || !b.Schema().Equal(op.Schema()) || b.Column(0).DataType().ID() != arrow.INT64 || b.Column(3).DataType().ID() != arrow.INT32 {
			t.Fatal("logical column order changed", b.Schema())
		}
		var pairs []string
		for i := range int(b.NumRows()) {
			pairs = append(pairs, b.Column(2).ValueStr(i)+b.Column(5).ValueStr(i))
		}
		b.Release()
		want := []string{"ac", "ad", "bc", "bd", array.NullValueStr + "e"}
		if buildLeft {
			want[1], want[2] = "bc", "ad"
		}
		if !slices.Equal(pairs, want) {
			t.Fatalf("buildLeft=%v pairs=%v want=%v", buildLeft, pairs, want)
		}
		if _, err := op.Next(ctx); err != io.EOF {
			t.Fatal(err)
		}
		if err := op.Close(); err != nil || l.closes != 1 || r.closes != 1 {
			t.Fatal(err, l.closes, r.closes)
		}
		mem.AssertSize(t, 0)
	}
}

func TestHashJoinDuplicateChainResumes(t *testing.T) {
	for _, early := range []bool{false, true} {
		ctx, l := fixture(t)
		ctxR, r := fixture(t)
		// One probe row has more matching build rows than fit in one batch.
		b := array.NewRecordBuilder(compute.GetAllocator(ctxR), r.schema)
		for range joinBatchSize + 1 {
			b.Field(0).(*array.Int64Builder).Append(1)
			b.Field(1).(*array.StringBuilder).Append("x")
		}
		r.batches = append(r.batches, b.NewRecordBatch())
		b.Release()
		op, err := NewHashJoin(l, r, []string{"id"}, []string{"id"}, false)
		if err != nil {
			t.Fatal(err)
		}
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := op.Next(cancelled); !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		batch, err := op.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if batch.NumRows() != joinBatchSize || batch.Column(3).ValueStr(0) != "A" {
			t.Fatal("wrong first batch")
		}
		if !early {
			last, err := op.Next(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if last.NumRows() != 7 || last.Column(3).ValueStr(0) != "x" || last.Column(0).ValueStr(6) != "6" {
				t.Fatal("missing or duplicated matches")
			}
			last.Release()
		}
		if err := op.Close(); err != nil {
			t.Fatal(err)
		}
		if batch.Column(3).ValueStr(1) != "x" {
			t.Error("closing join invalidated output")
		}
		batch.Release()
		if _, err := op.Next(ctx); err != io.EOF {
			t.Fatal(err)
		}
	}
}

func TestHashJoinEmptyBuildAndInvalidKeys(t *testing.T) {
	ctx, l := fixture(t)
	r := &source{schema: l.schema}
	for _, keys := range [][]string{nil, {"id", "name"}, {"missing"}, {"name"}} {
		if _, err := NewHashJoin(l, r, keys, []string{"id"}, false); err == nil {
			t.Fatalf("accepted %v", keys)
		}
	}
	if l.closes != 0 || r.closes != 0 {
		t.Fatal("constructor closed input on failure")
	}
	op, err := NewHashJoin(l, r, []string{"id"}, []string{"id"}, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := op.Next(ctx); err != io.EOF {
		t.Fatalf("empty build: %v", err)
	}
	if err := op.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestHashJoinUpstreamFailure(t *testing.T) {
	// Failing after the first batch exercises cleanup of either a partially
	// indexed build input or an unfinished output batch on the probe side.
	failure := errors.New("second batch failed")
	for _, buildLeft := range []bool{false, true} {
		ctx, left := fixture(t)
		_, right := fixture(t)
		partial, err := NewFilter(left, func(ctx context.Context, b arrow.RecordBatch) (*array.Boolean, error) {
			if b.Column(0).(*array.Int64).Value(0) > 1 {
				return nil, failure
			}
			mask := array.NewBooleanBuilder(compute.GetAllocator(ctx))
			defer mask.Release()
			for range b.NumRows() {
				mask.Append(true)
			}
			return mask.NewBooleanArray(), nil
		})
		if err != nil {
			t.Fatal(err)
		}
		op, err := NewHashJoin(partial, right, []string{"id"}, []string{"id"}, buildLeft)
		if err != nil {
			t.Fatal(err)
		}
		if b, err := op.Next(ctx); b != nil || !errors.Is(err, failure) {
			t.Fatalf("got %v and %v", b, err)
		}
		if err := op.Close(); err != nil || left.closes != 1 || right.closes != 1 {
			t.Fatal(err, left.closes, right.closes)
		}
	}
}
