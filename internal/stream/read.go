package stream

import (
	"context"
	"errors"
	"io"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/ipc"

	"queryfleet/internal/operator"
)

// Read takes ownership of the RPC cancellation function, including on error.
// recv must unblock when cancel is called.
func Read(ctx context.Context, recv func() ([]byte, error), cancel context.CancelFunc) (operator.Operator, error) {
	if err := ctx.Err(); err != nil {
		cancel()
		return nil, err
	}
	src := &receiver{recv: recv}
	r, err := ipc.NewReader(src, ipc.WithAllocator(compute.GetAllocator(ctx)))
	if err != nil {
		cancel()
		if src.err != nil {
			return nil, src.err
		}
		return nil, err
	}
	return &batches{schema: r.Schema(), reader: r, src: src, cancel: cancel}, nil
}

type receiver struct {
	recv func() ([]byte, error)
	data []byte
	err  error
}

func (s *receiver) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if len(s.data) == 0 {
		s.data, s.err = s.recv()
		// Arrow accepts raw EOF between batches. Require our explicit end marker.
		if s.err == io.EOF {
			s.err = io.ErrUnexpectedEOF
		}
		if s.err != nil {
			return 0, s.err
		}
		if len(s.data) == 0 || len(s.data) > maxChunk {
			s.err = errors.New("invalid Arrow IPC chunk size")
			return 0, s.err
		}
	}
	n := copy(p, s.data)
	s.data = s.data[n:]
	return n, nil
}

type batches struct {
	schema *arrow.Schema
	reader *ipc.Reader
	src    *receiver
	cancel context.CancelFunc
}

func (b *batches) Schema() *arrow.Schema { return b.schema }

func (b *batches) Next(ctx context.Context) (arrow.RecordBatch, error) {
	if b.reader == nil {
		return nil, io.EOF
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// A shorter Next deadline must also interrupt a blocked receive.
	stop := context.AfterFunc(ctx, b.cancel)
	defer stop()
	if b.reader.Next() {
		batch := b.reader.RecordBatch()
		batch.Retain()
		return batch, nil
	}
	defer b.Close()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if b.src.err != nil {
		// Return the original RPC status even if Arrow has wrapped it.
		return nil, b.src.err
	}
	if err := b.reader.Err(); err != nil {
		return nil, err
	}
	// RPC status arrives after the IPC end marker. Check both.
	if len(b.src.data) == 0 {
		if _, err := b.src.recv(); err != nil {
			return nil, err
		}
	}
	return nil, errors.New("unexpected data after Arrow IPC end marker")
}

func (b *batches) Close() error {
	if b.reader != nil {
		b.cancel()
		b.reader.Release()
		b.reader, b.src = nil, nil
	}
	return nil
}
