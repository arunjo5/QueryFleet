package operator

import (
	"context"
	"errors"
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
)

// NewProject selects columns by exact name in the requested order. A column
// can appear more than once in the output, but must be unique in the input.
func NewProject(input Operator, names []string) (Operator, error) {
	if input == nil || len(names) == 0 {
		return nil, errors.New("project: need an input and at least one column")
	}

	// Resolve names once, before pulling any data.
	src := input.Schema()
	indices := make([]int, len(names))
	fields := make([]arrow.Field, len(names))
	for i, name := range names {
		matches := src.FieldIndices(name)
		switch len(matches) {
		case 0:
			return nil, fmt.Errorf("project: unknown column %q", name)
		case 1:
			indices[i] = matches[0]
			fields[i] = src.Field(matches[0])
		default:
			return nil, fmt.Errorf("project: ambiguous column %q", name)
		}
	}

	md := src.Metadata()
	schema := arrow.NewSchemaWithEndian(fields, &md, src.Endianness())
	apply := func(_ context.Context, in arrow.RecordBatch) (arrow.RecordBatch, error) {
		cols := make([]arrow.Array, len(indices))
		for i, index := range indices {
			cols[i] = in.Column(index)
		}
		// NewRecordBatch retains the chosen arrays without copying their buffers.
		return array.NewRecordBatch(schema, cols, in.NumRows()), nil
	}
	return &transform{input: input, schema: schema, apply: apply}, nil
}
