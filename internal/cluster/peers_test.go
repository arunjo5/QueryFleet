package cluster

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/grpc/connectivity"

	pb "queryfleet/internal/rpcpb"
)

func TestDropReleasesOnlyThatQuery(t *testing.T) {
	var w Worker
	var first, second peers
	w.readers.Store("first", &first)
	w.readers.Store("second", &second)
	const addr = "127.0.0.1:50052"
	a, err := first.connect(addr)
	if err != nil {
		t.Fatal(err)
	}
	b, err := second.connect(addr)
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	for range 2 {
		if _, err := w.Drop(t.Context(), &pb.QueryID{Id: "first"}); err != nil {
			t.Fatal(err)
		}
	}
	if _, ok := w.readers.Load("first"); ok || a.GetState() != connectivity.Shutdown {
		t.Fatal("dropped query kept its connection")
	}
	if _, err := first.connect(addr); !errors.Is(err, context.Canceled) {
		t.Fatalf("late fetch after cleanup: %v", err)
	}
	if c, err := second.connect(addr); err != nil || c != b || c.GetState() == connectivity.Shutdown {
		t.Fatalf("other query lost its connection: %v", err)
	}
}
