package operator

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"

	"queryfleet/internal/row"
)

const joinBatchSize = 4096

// NewHashJoin joins equal, non-null keys. Either side can supply the hash
// table, but output fields always follow the logical left-to-right order.
func NewHashJoin(left, right Operator, leftKeys, rightKeys []string, buildLeft bool) (Operator, error) {
	if left == nil || right == nil || len(leftKeys) == 0 || len(leftKeys) != len(rightKeys) {
		return nil, errors.New("join: expected two inputs with matching nonempty key lists")
	}
	ls, rs := left.Schema(), right.Schema()
	fields := append(ls.Fields(), rs.Fields()...)
	for _, field := range fields {
		if !row.Supported(field.Type) {
			return nil, fmt.Errorf("join: unsupported column %q of type %s", field.Name, field.Type)
		}
	}
	lk, rk := make([]int, len(leftKeys)), make([]int, len(rightKeys))
	for i, name := range leftKeys {
		l, r := ls.FieldIndices(name), rs.FieldIndices(rightKeys[i])
		if len(l) != 1 || len(r) != 1 {
			return nil, fmt.Errorf("join: missing or ambiguous key pair %q, %q", name, rightKeys[i])
		}
		lk[i], rk[i] = l[0], r[0]
		a, b := ls.Field(l[0]).Type, rs.Field(r[0]).Type
		if !compatibleKeys(a, b) {
			return nil, fmt.Errorf("join: incompatible key types %s and %s", a, b)
		}
	}
	if !buildLeft {
		left, right, lk, rk = right, left, rk, lk
	}
	return &hashJoin{
		schema: arrow.NewSchema(fields, nil), buildLeft: buildLeft,
		build: left, probe: right, buildKeys: lk, probeKeys: rk,
	}, nil
}

// The key encoder widens integer and floating inputs within their own
// families. Decimal keys must use the same scale for unscaled equality.
func compatibleKeys(a, b arrow.DataType) bool {
	if arrow.TypeEqual(a, b) {
		return true
	}
	switch a.ID() {
	case arrow.INT32, arrow.INT64:
		return b.ID() == arrow.INT32 || b.ID() == arrow.INT64
	case arrow.FLOAT32, arrow.FLOAT64:
		return b.ID() == arrow.FLOAT32 || b.ID() == arrow.FLOAT64
	case arrow.DECIMAL128:
		return b.ID() == arrow.DECIMAL128 && a.(*arrow.Decimal128Type).Scale == b.(*arrow.Decimal128Type).Scale
	}
	return false
}

// Each hash bucket points into a single dense slice of row references. This
// avoids allocating a separate Go slice for every distinct key. Zero ends a
// duplicate chain. Payloads remain in the original build batches.
type joinRef struct{ batch, index, next int }

type hashJoin struct {
	schema               *arrow.Schema
	buildLeft            bool
	build, probe         Operator
	buildKeys, probeKeys []int
	batches              []arrow.RecordBatch
	heads                map[string]int
	refs                 []joinRef

	// A single probe row can match more than a full output batch. Keep its
	// position and next match between calls instead of buffering all pairs.
	current arrow.RecordBatch
	keys    []arrow.Array
	pos     int
	match   int
	scratch []byte
}

func (j *hashJoin) Schema() *arrow.Schema { return j.schema }

func joinColumns(b arrow.RecordBatch, indices []int) []arrow.Array {
	cols := make([]arrow.Array, len(indices))
	for i, k := range indices {
		cols[i] = b.Column(k)
	}
	return cols
}

func (j *hashJoin) index(ctx context.Context) error {
	n := 0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		b, err := j.build.Next(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		j.batches = append(j.batches, b)
		n += int(b.NumRows())
	}
	j.heads = make(map[string]int, n)
	j.refs = make([]joinRef, 1, n+1)
	// Prepending in reverse keeps duplicates in input order even when they
	// span files. All lookups use full keys, so hash collisions remain safe.
	for k := len(j.batches) - 1; k >= 0; k-- {
		b := j.batches[k]
		cols := joinColumns(b, j.buildKeys)
		for i := int(b.NumRows()) - 1; i >= 0; i-- {
			if i%1024 == 0 && ctx.Err() != nil {
				return ctx.Err()
			}
			key, hasNull := row.Key(j.scratch[:0], cols, i)
			j.scratch = key
			if hasNull {
				continue
			}
			s := string(key)
			j.refs = append(j.refs, joinRef{k, i, j.heads[s]})
			j.heads[s] = len(j.refs) - 1
		}
	}
	return nil
}

func (j *hashJoin) findMatch(ctx context.Context) error {
	if len(j.heads) == 0 {
		return io.EOF
	}
	for j.match == 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		if j.current == nil || j.pos == int(j.current.NumRows()) {
			if j.current != nil {
				j.current.Release()
				j.current = nil
			}
			b, err := j.probe.Next(ctx)
			if err != nil {
				return err
			}
			j.current, j.pos = b, 0
			j.keys = joinColumns(b, j.probeKeys)
			continue
		}
		key, hasNull := row.Key(j.scratch[:0], j.keys, j.pos)
		j.scratch = key
		j.pos++
		if !hasNull {
			j.match = j.heads[string(key)]
		}
	}
	return nil
}

func (j *hashJoin) Next(ctx context.Context) (arrow.RecordBatch, error) {
	if j.probe == nil {
		return nil, io.EOF
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if j.heads == nil {
		if err := j.index(ctx); err != nil {
			return nil, errors.Join(err, j.Close())
		}
	}
	out := array.NewRecordBuilder(compute.GetAllocator(ctx), j.schema)
	defer out.Release()
	for n := 0; n < joinBatchSize; n++ {
		if n%1024 == 0 && ctx.Err() != nil {
			return nil, errors.Join(ctx.Err(), j.Close())
		}
		if j.match == 0 {
			err := j.findMatch(ctx)
			if err == io.EOF {
				if err := j.Close(); err != nil {
					return nil, err
				}
				if n == 0 {
					return nil, io.EOF
				}
				break
			}
			if err != nil {
				return nil, errors.Join(err, j.Close())
			}
		}
		if n == 0 {
			out.Reserve(joinBatchSize)
		}
		ref := j.refs[j.match]
		l, li, r, ri := j.batches[ref.batch], ref.index, j.current, j.pos-1
		if !j.buildLeft {
			l, li, r, ri = r, ri, l, li
		}
		for i, col := range l.Columns() {
			if err := row.Append(out.Field(i), col, li); err != nil {
				return nil, errors.Join(err, j.Close())
			}
		}
		for i, col := range r.Columns() {
			if err := row.Append(out.Field(int(l.NumCols())+i), col, ri); err != nil {
				return nil, errors.Join(err, j.Close())
			}
		}
		j.match = ref.next
	}
	return out.NewRecordBatch(), nil
}

func (j *hashJoin) Close() error {
	if j.probe == nil {
		return nil
	}
	if j.current != nil {
		j.current.Release()
	}
	for _, b := range j.batches {
		b.Release()
	}
	err := errors.Join(j.build.Close(), j.probe.Close())
	*j = hashJoin{schema: j.schema}
	return err
}
