package storage

import (
	"context"
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/parquet/metadata"

	"queryfleet/internal/operator"
)

// Range is an inclusive constraint on one signed int32, int64 or Date32
// column. Dates use Arrow's native unit, days since 1970-01-01.
type Range struct {
	Column   string
	Min, Max int64
}

func (r Range) bind(schema *arrow.Schema) (int, error) {
	if r.Min > r.Max {
		return 0, fmt.Errorf("invalid range [%d, %d]", r.Min, r.Max)
	}
	indices := schema.FieldIndices(r.Column)
	if len(indices) != 1 {
		return 0, fmt.Errorf("missing or ambiguous filter column %q", r.Column)
	}
	i := indices[0]
	switch schema.Field(i).Type.ID() {
	case arrow.INT32, arrow.INT64, arrow.DATE32:
		return i, nil
	default:
		return 0, fmt.Errorf("range on %q does not support %s", r.Column, schema.Field(i).Type)
	}
}

// excludes returns true only when the footer proves that no row can pass.
// Treat unavailable statistics as unknown and let the exact predicate decide.
func (r Range) excludes(group *metadata.RowGroupMetaData, index int) bool {
	chunk, err := group.ColumnChunk(index)
	if err != nil {
		return false
	}
	stats, err := chunk.Statistics()
	if err != nil || stats == nil {
		return false
	}
	if stats.HasNullCount() && stats.NullCount() == group.NumRows() {
		return true
	}
	if !stats.HasMinMax() {
		return false
	}
	switch bounds := stats.(type) {
	case *metadata.Int32Statistics: // Includes the physical representation of Date32.
		return int64(bounds.Max()) < r.Min || int64(bounds.Min()) > r.Max
	case *metadata.Int64Statistics:
		return bounds.Max() < r.Min || bounds.Min() > r.Max
	default:
		return false
	}
}

func (r Range) predicate(schema *arrow.Schema) operator.Predicate {
	// bind validated the column in the file. Its index may have shifted when
	// unneeded physical columns were removed.
	index := schema.FieldIndices(r.Column)[0]
	return func(ctx context.Context, batch arrow.RecordBatch) (*array.Boolean, error) {
		mask := array.NewBooleanBuilder(compute.GetAllocator(ctx))
		defer mask.Release()
		col := batch.Column(index)
		mask.Reserve(col.Len())
		switch a := col.(type) {
		case *array.Int32:
			appendMatches(mask, a, a.Int32Values(), r)
		case *array.Int64:
			appendMatches(mask, a, a.Int64Values(), r)
		case *array.Date32:
			appendMatches(mask, a, a.Date32Values(), r)
		default:
			return nil, fmt.Errorf("unexpected range column type %T", a)
		}
		return mask.NewBooleanArray(), nil
	}
}

func appendMatches[T ~int32 | ~int64](mask *array.BooleanBuilder, col arrow.Array, values []T, r Range) {
	for i, v := range values {
		if col.IsNull(i) {
			mask.AppendNull()
		} else {
			mask.Append(r.Min <= int64(v) && int64(v) <= r.Max)
		}
	}
}
