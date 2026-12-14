package operator

import (
	"io"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
)

func TestPartialAndFinalAggregate(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "g", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "n", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
		{Name: "price", Type: &arrow.Decimal128Type{Precision: 12, Scale: 2}, Nullable: true},
	}, nil)
	n, price := aggregateColumn("n"), aggregateColumn("price")
	calls := []Aggregate{{"count", nil, "rows"}, {"count", n, "nonnull"}, {"sum", n, "total"}, {"avg", n, "mean"}, {"avg", price, "priceavg"}, {"min", n, "low"}, {"max", n, "high"}, {"sum", price, "prices"}}
	for _, test := range []struct {
		name   string
		keys   []string
		shards []string
		want   []string
	}{
		{"uneven", []string{"g"}, []string{`[{"n":2,"price":"1.10"},{"n":4,"price":"1.00"},{}]`, `[{"n":9,"price":"4.50"}]`, `[{}]`}, []string{"5", "3", "15", "5", "2.2", "2", "9", "6.6"}},
		{"empty", nil, []string{"[]", "[]"}, []string{"0", "0", "", "", "", "", "", ""}},
		{"wide subtotal", nil, []string{`[{"n":9223372036854775807},{"n":3}]`, `[{"n":-9223372036854775807}]`}, []string{"3", "3", "3", "1", "", "-9223372036854775807", "9223372036854775807", ""}},
	} {
		t.Run(test.name, func(t *testing.T) {
			partials := &source{}
			defer partials.Close()
			for _, data := range test.shards {
				ctx, in := aggregateInput(t, schema, data)
				partial, err := NewPartialAggregate(in, test.keys, calls)
				if err != nil {
					t.Fatal(err)
				}
				partials.schema = partial.Schema()
				b, err := partial.Next(ctx)
				if err != nil {
					t.Fatal(err)
				}
				partials.batches = append(partials.batches, b)
				partial.Close()
			}
			final, err := NewFinalAggregate(partials, test.keys, calls)
			if err != nil {
				t.Fatal(err)
			}
			defer final.Close()
			b, err := final.Next(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			defer b.Release()
			if b.NumRows() != 1 {
				t.Fatalf("got %d rows", b.NumRows())
			}
			if _, ok := b.Column(len(test.keys) + 2).(*array.Int64); !ok {
				t.Fatal("integer sum lost its type")
			}
			for j, want := range test.want {
				col := b.Column(len(test.keys) + j)
				if (want == "") != col.IsNull(0) || want != "" && col.ValueStr(0) != want {
					t.Errorf("%s: got %s want %s", calls[j].Output, col.ValueStr(0), want)
				}
			}
			if _, err := final.Next(t.Context()); err != io.EOF {
				t.Fatal(err)
			}
		})
	}
}
