package row

import (
	"bytes"
	"math"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

func TestCompositeKeyBoundaries(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "a", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "b", Type: arrow.BinaryTypes.String},
	}, nil)
	b, _, err := array.RecordFromJSON(memory.DefaultAllocator, schema, strings.NewReader(
		`[{"a":"a","b":"bc"},{"a":"ab","b":"c"},{"a":"","b":"abc"},{"a":null,"b":"abc"}]`))
	if err != nil {
		t.Fatal(err)
	}
	defer b.Release()
	seen := map[string]bool{}
	var scratch []byte
	for i := range 4 {
		key, null := Key(scratch[:0], b.Columns(), i)
		if seen[string(key)] || null != (i == 3) {
			t.Fatalf("invalid composite key for row %d: %v", i, key)
		}
		seen[string(key)] = true
		scratch = key
	}
}

func TestFloatingKeysAgreeWithComparison(t *testing.T) {
	builder := array.NewFloat64Builder(memory.DefaultAllocator)
	defer builder.Release()
	builder.AppendValues([]float64{0, math.Copysign(0, -1), math.NaN(), math.Float64frombits(0x7ff8000000000002), 1}, nil)
	values := builder.NewFloat64Array()
	defer values.Release()
	for i := range values.Len() {
		x, _ := Key(nil, []arrow.Array{values}, i)
		for j := range values.Len() {
			y, _ := Key(nil, []arrow.Array{values}, j)
			if bytes.Equal(x, y) != (Compare(values, i, values, j) == 0) {
				t.Errorf("comparison and hashing disagree for %d, %d", i, j)
			}
		}
	}
}
