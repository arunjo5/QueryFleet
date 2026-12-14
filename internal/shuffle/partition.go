package shuffle

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"os"
	"path/filepath"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/ipc"

	"queryfleet/internal/operator"
	"queryfleet/internal/row"
)

const batchRows = 4096

type bucket struct {
	file    *os.File
	buf     *bufio.Writer
	writer  *ipc.Writer
	builder *array.RecordBuilder
	rows    int
}

func (b *bucket) flush() error {
	if b.rows == 0 {
		return nil
	}
	batch := b.builder.NewRecordBatch()
	defer batch.Release()
	b.rows = 0
	return b.writer.Write(batch)
}

func (b *bucket) close() (int64, error) {
	if b.builder != nil {
		b.builder.Release()
	}
	err := errors.Join(b.writer.Close(), b.buf.Flush())
	size, seekErr := b.file.Seek(0, io.SeekCurrent)
	return size, errors.Join(err, seekErr, b.file.Close())
}

func partition(ctx context.Context, dir string, in operator.Operator, keys []string, n uint32) (size int64, err error) {
	if n == 0 || (n > 1 && len(keys) == 0) {
		return 0, errors.New("invalid shuffle layout")
	}
	schema := in.Schema()
	indices := make([]int, len(keys))
	for i, name := range keys {
		ids := schema.FieldIndices(name)
		if len(ids) != 1 || !row.Supported(schema.Field(ids[0]).Type) {
			return 0, fmt.Errorf("invalid partition key %q", name)
		}
		indices[i] = ids[0]
	}
	var outputs []*bucket
	defer func() {
		for _, out := range outputs {
			bytes, closeErr := out.close()
			size += bytes
			err = errors.Join(err, closeErr)
		}
	}()
	mem := compute.GetAllocator(ctx)
	for i := range n {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		file, err := os.Create(filepath.Join(dir, bucketName(i)))
		if err != nil {
			return 0, err
		}
		buf := bufio.NewWriterSize(file, 64<<10)
		out := &bucket{file: file, buf: buf, writer: ipc.NewWriter(buf, ipc.WithSchema(schema), ipc.WithAllocator(mem))}
		if n > 1 {
			out.builder = array.NewRecordBuilder(mem, schema)
		}
		outputs = append(outputs, out)
	}
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		batch, err := in.Next(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			return 0, err
		}
		if n == 1 {
			err = outputs[0].writer.Write(batch)
		} else {
			err = distribute(ctx, batch, indices, outputs)
		}
		batch.Release()
		if err != nil {
			return 0, err
		}
	}
	for _, out := range outputs {
		if err := out.flush(); err != nil {
			return 0, err
		}
	}
	return 0, nil
}

func distribute(ctx context.Context, b arrow.RecordBatch, indices []int, outputs []*bucket) error {
	keys := make([]arrow.Array, len(indices))
	for i, col := range indices {
		keys[i] = b.Column(col)
	}
	var key []byte
	// The same typed key encoding is used by joins and aggregation. A stable
	// hash keeps matching keys together across processes and repeated runs.
	h := fnv.New64a()
	for i := range int(b.NumRows()) {
		if i%1024 == 0 && ctx.Err() != nil {
			return ctx.Err()
		}
		key, _ = row.Key(key[:0], keys, i)
		h.Reset()
		h.Write(key)
		out := outputs[h.Sum64()%uint64(len(outputs))]
		for col, src := range b.Columns() {
			if err := row.Append(out.builder.Field(col), src, i); err != nil {
				return err
			}
		}
		out.rows++
		if out.rows == batchRows {
			if err := out.flush(); err != nil {
				return err
			}
		}
	}
	return nil
}
