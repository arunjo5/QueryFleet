package operator

import (
	"context"
	"errors"
	"io"
	"slices"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/array"
)

func TestLimitStopsAtBoundary(t *testing.T) {
	for _, tc := range []struct {
		limit  int64
		want   []int64
		unread int
	}{
		{0, nil, 2},
		{1, []int64{1}, 1},
		{2, []int64{1, 2}, 1},
		{3, []int64{1, 2, 3}, 0},
		{10, []int64{1, 2, 3, 4, 5, 6}, 0},
	} {
		ctx, src := fixture(t)
		op, err := NewLimit(src, tc.limit)
		if err != nil {
			t.Fatal(err)
		}
		var got []int64
		for {
			b, err := op.Next(ctx)
			if err == io.EOF {
				break
			}
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, b.Column(0).(*array.Int64).Int64Values()...)
			b.Release()
		}
		if !slices.Equal(got, tc.want) || len(src.batches) != tc.unread {
			t.Errorf("limit %d: got %v with %d unread batches", tc.limit, got, len(src.batches))
		}
		op.Close()
		op.Close()
		if src.closes != 1 || op.Schema() != src.schema {
			t.Error("limit did not preserve source contract")
		}
	}
}

func TestLimitPreservesSliceAndOwnership(t *testing.T) {
	ctx, src := fixture(t)
	if _, err := NewLimit(src, -1); err == nil {
		t.Fatal("negative limit accepted")
	}
	op, err := NewLimit(src, 1)
	if err != nil {
		t.Fatal(err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := op.Next(cancelled); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	first := src.batches[0].Column(0).Data().Buffers()[1]
	b, err := op.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Release()
	op.Close()
	if b.Column(0).Data().Buffers()[1] != first || b.Column(0).ValueStr(0) != "1" {
		t.Fatal("limit must retain the input buffer after close")
	}
}
