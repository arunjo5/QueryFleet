package integration_test

import (
	"context"
	"fmt"
	"io"
	"os"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"

	"queryfleet/internal/cluster"
	pb "queryfleet/internal/rpcpb"
)

func TestTPCHBenchmark(t *testing.T) {
	binary := os.Getenv("QUERYFLEET_BENCH_WORKER")
	if binary == "" {
		t.Skip("run the SF10 benchmark script")
	}
	dir := os.Getenv("QUERYFLEET_BENCH_DATA")
	answers := readAnswers(t, os.Getenv("QUERYFLEET_BENCH_ANSWERS"))
	out, err := os.OpenFile(os.Getenv("QUERYFLEET_BENCH_CSV"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := out.Close(); err != nil {
			t.Error(err)
		}
	}()
	if _, err := fmt.Fprintln(out, "engine,parallelism,query,sample,elapsed_ns,rows"); err != nil {
		t.Fatal(err)
	}

	for _, width := range []int{1, 2, 4, 8} {
		ok := t.Run(fmt.Sprintf("workers=%d", width), func(t *testing.T) {
			startup, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			f := recoveryFleet(t, startup, binary, dir, width)
			before := status(t, f.client)
			if len(before.Workers) != width {
				t.Fatalf("got %d workers, expected %d", len(before.Workers), width)
			}
			for _, name := range tpchQueries {
				want := answers[name]
				// Keep sample zero in the raw CSV as the untallied warmup.
				for sample := range 4 {
					t.Logf("workers=%d query=%s sample=%d", width, name, sample)
					elapsed := measureQuery(t, f.client, want)
					after := status(t, f.client)
					checkDispatch(t, name, before, after)
					before = after
					if _, err := fmt.Fprintf(out, "queryfleet,%d,%s,%d,%d,%d\n", width, name, sample, elapsed.Nanoseconds(), len(want.Rows)); err != nil {
						t.Fatal(err)
					}
				}
			}
		})
		if !ok {
			return
		}
	}
}

// The fixtures return at most 20 rows. Keep their Arrow batches alive so
// comparison with DuckDB runs entirely outside the client timer.
func measureQuery(t *testing.T, client pb.CoordinatorClient, want answer) time.Duration {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	var batches []arrow.RecordBatch
	start := time.Now()
	op, err := cluster.Query(ctx, client, want.SQL)
	if err != nil {
		t.Fatal(err)
	}
	schema := op.Schema()
	for {
		b, err := op.Next(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			op.Close()
			t.Fatal(err)
		}
		defer b.Release()
		batches = append(batches, b)
	}
	if err := op.Close(); err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(start)

	checkColumns(t, schema, want)
	n := 0
	for _, b := range batches {
		if err := compareBatch(b, n, want); err != nil {
			t.Fatal(err)
		}
		n += int(b.NumRows())
	}
	if n != len(want.Rows) {
		t.Fatalf("got %d rows, want %d", n, len(want.Rows))
	}
	return elapsed
}
