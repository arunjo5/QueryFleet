// Package stream carries one Arrow IPC stream over a sequence of RPC messages.
package stream

import (
	"bufio"
	"bytes"
	"context"
	"io"

	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/ipc"

	"queryfleet/internal/operator"
)

const maxChunk = 256 << 10

// Write consumes and releases each batch, leaving the caller to close op.
func Write(ctx context.Context, op operator.Operator, send func([]byte) error) (err error) {
	sink := &sender{ctx: ctx, send: send}
	// Large writes bypass bufio, so sender enforces the chunk limit.
	buf := bufio.NewWriterSize(sink, maxChunk)
	w := ipc.NewWriter(buf, ipc.WithSchema(op.Schema()), ipc.WithAllocator(compute.GetAllocator(ctx)))
	defer func() {
		// Close writes the schema even for zero rows. Suppress writes on failure.
		if sink.err == nil {
			sink.err = err
		}
		closeErr := w.Close()
		if sink.err != nil {
			err = sink.err
		} else if closeErr != nil {
			err = closeErr
		} else {
			err = buf.Flush()
		}
	}()

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		b, err := op.Next(ctx)
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		err = w.Write(b)
		b.Release()
		if err != nil {
			return err
		}
		if err := buf.Flush(); err != nil {
			return err
		}
	}
}

type sender struct {
	ctx  context.Context
	send func([]byte) error
	err  error
}

func (s *sender) Write(p []byte) (int, error) {
	n := 0
	for len(p) > 0 && s.err == nil {
		if s.err = s.ctx.Err(); s.err != nil {
			break
		}
		size := min(len(p), maxChunk)
		// The transport may retain these bytes after Arrow reuses the buffer.
		if s.err = s.send(bytes.Clone(p[:size])); s.err != nil {
			break
		}
		n += size
		p = p[size:]
	}
	return n, s.err
}

// Copy relays an existing IPC file without rebuilding Arrow batches.
func Copy(ctx context.Context, r io.Reader, send func([]byte) error) error {
	sink := &sender{ctx: ctx, send: send}
	// Hide file.WriteTo so CopyBuffer uses the RPC chunk size.
	_, err := io.CopyBuffer(sink, struct{ io.Reader }{r}, make([]byte, maxChunk))
	return err
}
