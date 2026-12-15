package shuffle

import (
	"context"
	"errors"
	"io"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

var schema = arrow.NewSchema([]arrow.Field{
	{Name: "k", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	{Name: "s", Type: arrow.BinaryTypes.String},
	{Name: "id", Type: arrow.PrimitiveTypes.Int64},
}, nil)

type input struct {
	data string
	end  error
}

func (in *input) Schema() *arrow.Schema { return schema }
func (in *input) Next(ctx context.Context) (arrow.RecordBatch, error) {
	if in.data == "" {
		return nil, in.end
	}
	data := in.data
	in.data = ""
	b, _, err := array.RecordFromJSON(compute.GetAllocator(ctx), schema, strings.NewReader(data))
	return b, err
}
func (in *input) Close() error { return nil }

func TestShuffleFiles(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	ctx := compute.WithAllocator(t.Context(), mem)
	store, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	id := Output{"q1", 1, 0, 1}
	data := `[{"k":1,"s":"a","id":1},{"k":2,"s":"b","id":2},{"k":1,"s":"a","id":3},{"s":"b","id":4},{"s":"b","id":5}]`
	var first []uint32
	for _, n := range []uint32{8, 8, 1} {
		id.Partition++
		keys := []string{"k", "s"}
		if n == 1 {
			keys = nil
		}
		size, err := store.Write(ctx, id, &input{data, io.EOF}, keys, n)
		if err != nil || size <= 0 {
			t.Fatal(size, err)
		}
		buckets := make([]uint32, 5)
		var ids []int
		for i := range n {
			file, err := store.Open(id, i)
			if err != nil {
				t.Fatal(err)
			}
			stat, err := file.Stat()
			if err != nil {
				t.Fatal(err)
			}
			size -= stat.Size()
			r, err := ipc.NewReader(file, ipc.WithAllocator(mem))
			if err != nil || !schema.Equal(r.Schema()) {
				t.Fatalf("schema: %v", err)
			}
			for r.Next() {
				for _, v := range r.RecordBatch().Column(2).(*array.Int64).Int64Values() {
					buckets[v-1] = i
					ids = append(ids, int(v))
				}
			}
			if err := r.Err(); err != nil {
				t.Fatal(err)
			}
			r.Release()
			file.Close()
		}
		if n > 1 {
			if first != nil && !slices.Equal(buckets, first) {
				t.Fatalf("unstable buckets %v, %v", first, buckets)
			}
			first = buckets
			if slices.Min(buckets) == slices.Max(buckets) {
				t.Fatal("all keys in one bucket")
			}
			slices.Sort(ids)
		}
		if size != 0 || !slices.Equal(ids, []int{1, 2, 3, 4, 5}) || buckets[0] != buckets[2] || buckets[3] != buckets[4] {
			t.Fatal(size, ids, buckets)
		}
	}
	if err := store.Drop(id.Query); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Open(id, 0); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
}

func TestNoPartialPublication(t *testing.T) {
	store, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	id := Output{"q", 1, 0, 1}
	fault := errors.New("failed after a batch")
	_, err = store.Write(t.Context(), id, &input{`[{"k":1,"s":"b","id":2}]`, fault}, nil, 1)
	if !errors.Is(err, fault) {
		t.Fatal(err)
	}
	if _, err := store.Open(id, 0); !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if _, err := store.Write(t.Context(), id, &input{end: io.EOF}, []string{"missing"}, 2); err == nil {
		t.Fatal("accepted missing key")
	}
	if err := store.Drop("../"); err == nil {
		t.Fatal("accepted traversal")
	}
	if _, err := store.Open(Output{"../", 1, 0, 1}, 0); err == nil {
		t.Fatal("accepted traversal")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := store.Write(ctx, id, &input{end: io.EOF}, nil, 1); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestAttemptIsolation(t *testing.T) {
	store, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	id := Output{Query: "q", Stage: 2, Partition: 3, Attempt: 1}
	for _, data := range []string{`[{"k":1,"s":"old","id":1}]`, `[{"k":1,"s":"new","id":2}]`} {
		if _, err := store.Write(t.Context(), id, &input{data, io.EOF}, nil, 1); err != nil {
			t.Fatal(err)
		}
		id.Attempt++
	}
	for _, attempt := range []uint32{2, 1} {
		id.Attempt = attempt
		f, err := store.Open(id, 0)
		if err != nil {
			t.Fatal(err)
		}
		r, err := ipc.NewReader(f)
		if err != nil {
			t.Fatal(err)
		}
		if !r.Next() || r.RecordBatch().Column(2).(*array.Int64).Value(0) != int64(attempt) {
			t.Fatalf("wrong data for attempt %d", attempt)
		}
		r.Release()
		f.Close()
	}
	if err := store.Drop("q"); err != nil {
		t.Fatal(err)
	}
	for _, attempt := range []uint32{1, 2} {
		id.Attempt = attempt
		if _, err := store.Open(id, 0); !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
	}
}
