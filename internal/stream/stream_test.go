package stream

import (
	"bytes"
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

type source struct {
	schema  *arrow.Schema
	batches []arrow.RecordBatch
	err     error
}

func (s *source) Schema() *arrow.Schema { return s.schema }
func (s *source) Next(context.Context) (arrow.RecordBatch, error) {
	if len(s.batches) == 0 {
		return nil, s.err
	}
	b := s.batches[0]
	s.batches = s.batches[1:]
	return b, nil
}
func (s *source) Close() error {
	for _, b := range s.batches {
		b.Release()
	}
	s.batches = nil
	return nil
}

func fixture(t *testing.T, texts ...string) (context.Context, *source) {
	t.Helper()
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { mem.AssertSize(t, 0) })
	s := &source{schema: arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "text", Type: arrow.BinaryTypes.String, Nullable: true},
	}, nil), err: io.EOF}
	t.Cleanup(func() { s.Close() })
	buf := array.NewRecordBuilder(mem, s.schema)
	defer buf.Release()
	for i, text := range texts {
		buf.Field(0).(*array.Int64Builder).AppendValues([]int64{int64(i), 0}, nil)
		buf.Field(1).(*array.StringBuilder).Append(text)
		buf.Field(1).AppendNull()
		s.batches = append(s.batches, buf.NewRecordBatch())
	}
	return compute.WithAllocator(t.Context(), mem), s
}

func encode(t *testing.T, ctx context.Context, s *source) [][]byte {
	t.Helper()
	var chunks [][]byte
	err := Write(ctx, s, func(b []byte) error {
		if len(b) == 0 || len(b) > maxChunk {
			t.Fatalf("chunk size %d", len(b))
		}
		chunks = append(chunks, b)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return chunks
}

func serve(chunks [][]byte, final error) func() ([]byte, error) {
	return func() ([]byte, error) {
		if len(chunks) == 0 {
			return nil, final
		}
		b := chunks[0]
		chunks = chunks[1:]
		return b, nil
	}
}

func TestBoundedRoundTrip(t *testing.T) {
	texts := []string{"", strings.Repeat("large", maxChunk), "end"}
	ctx, s := fixture(t, texts...)
	chunks := encode(t, ctx, s)
	if len(chunks) < 6 {
		t.Fatal("large batch was not split")
	}
	rpc, cancel := context.WithCancel(ctx)
	op, err := Read(rpc, serve(chunks, io.EOF), cancel)
	if err != nil {
		t.Fatal(err)
	}
	defer op.Close()
	if !op.Schema().Equal(s.schema) {
		t.Fatal(op.Schema())
	}
	for i, v := range texts {
		b, err := op.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer b.Release()
		text := b.Column(1).(*array.String)
		if text.Value(0) != v || !text.IsNull(1) || b.Column(0).(*array.Int64).Value(0) != int64(i) {
			t.Fatalf("incorrect batch %d", i)
		}
	}
	if _, err := op.Next(ctx); err != io.EOF || rpc.Err() == nil {
		t.Fatalf("end: %v, rpc: %v", err, rpc.Err())
	}
}

func TestEmptyAndSchemaOnly(t *testing.T) {
	ctx, s := fixture(t)
	s.schema = arrow.NewSchema([]arrow.Field{{Name: "price", Type: &arrow.Decimal128Type{Precision: 30, Scale: 6}, Nullable: true}}, nil)
	chunks := encode(t, ctx, s)
	stream := bytes.Join(chunks, nil)
	wire, err := EncodeSchema(s.schema)
	if err != nil || !bytes.Equal(wire, stream) {
		t.Fatalf("schema wire mismatch: %v", err)
	}
	schema, err := DecodeSchema(wire)
	if err != nil || !schema.Equal(s.schema) {
		t.Fatalf("schema %v, err %v", schema, err)
	}
	if _, err := DecodeSchema(wire[:len(wire)-1]); err == nil {
		t.Fatal("truncated schema accepted")
	}
	// IPC messages need not align with a transport boundary.
	var bytesAtATime [][]byte
	for i := range stream {
		bytesAtATime = append(bytesAtATime, stream[i:i+1])
	}
	op, err := Read(ctx, serve(bytesAtATime, io.EOF), func() {})
	if err != nil {
		t.Fatal(err)
	}
	defer op.Close()
	if !op.Schema().Equal(s.schema) {
		t.Fatal("missing schema")
	}
	if _, err := op.Next(ctx); err != io.EOF {
		t.Fatalf("empty result: %v", err)
	}
}

func TestFailuresAreNotEOF(t *testing.T) {
	ctx, s := fixture(t, "one")
	chunks := encode(t, ctx, s)
	status := errors.New("worker lost")
	for _, tc := range []struct {
		name        string
		chunks      [][]byte
		final, want error
	}{
		{"before schema", nil, status, status},
		{"missing schema", nil, io.EOF, io.ErrUnexpectedEOF},
		{"missing final marker", chunks[:len(chunks)-1], io.EOF, io.ErrUnexpectedEOF},
		{"mid batch", [][]byte{chunks[0][:len(chunks[0])-1]}, status, status},
		{"terminal RPC status", chunks, status, status},
		{"trailing bytes", append(chunks, []byte{1}), io.EOF, nil},
		{"empty chunk", [][]byte{nil}, io.EOF, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rpc, cancel := context.WithCancel(ctx)
			op, err := Read(rpc, serve(tc.chunks, tc.final), cancel)
			if err == nil {
				defer op.Close()
				for err == nil {
					var b arrow.RecordBatch
					b, err = op.Next(ctx)
					if b != nil {
						b.Release()
					}
				}
			}
			if rpc.Err() == nil || err == io.EOF || (tc.want != nil && err != tc.want) {
				t.Fatalf("err=%v, rpc=%v, want %v", err, rpc.Err(), tc.want)
			}
		})
	}
}

func TestWriterStopsAfterFailure(t *testing.T) {
	failure := errors.New("send failed")
	ctx, s := fixture(t, "first", "second")
	calls := 0
	err := Write(ctx, s, func([]byte) error { calls++; return failure })
	if err != failure || calls != 1 || len(s.batches) != 1 {
		t.Fatalf("err=%v, sends=%d, remaining=%d", err, calls, len(s.batches))
	}
	s.err = failure
	calls = 0
	if err := Write(ctx, s, func([]byte) error { calls++; return nil }); err != failure || calls != 1 {
		t.Fatalf("err=%v, sends=%d", err, calls)
	}
}

func TestEarlyCloseAndNextCancellation(t *testing.T) {
	ctx, s := fixture(t, "first", "second")
	chunks := encode(t, ctx, s)
	for _, early := range []bool{true, false} {
		rpc, cancel := context.WithCancel(ctx)
		calls := 0
		op, err := Read(rpc, func() ([]byte, error) {
			calls++
			if calls == 1 {
				return chunks[0], nil
			}
			<-rpc.Done()
			return nil, rpc.Err()
		}, cancel)
		if err != nil {
			t.Fatal(err)
		}
		b, err := op.Next(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !early {
			short, stop := context.WithTimeout(ctx, 20*time.Millisecond)
			_, err = op.Next(short)
			stop()
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("Next: %v", err)
			}
		}
		op.Close()
		if rpc.Err() == nil || (early && calls != 1) {
			t.Fatalf("rpc: %v, reads=%d", rpc.Err(), calls)
		}
		if b.Column(1).ValueStr(0) != "first" {
			t.Fatal("released caller's batch")
		}
		b.Release()
		if _, err := op.Next(ctx); err != io.EOF {
			t.Fatal(err)
		}
	}
}
