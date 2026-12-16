package cluster_test

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"queryfleet/internal/cluster"
	"queryfleet/internal/execution"
	pb "queryfleet/internal/rpcpb"
	"queryfleet/internal/shuffle"
)

func fleet(t *testing.T, tables execution.Tables, options ...grpc.ServerOption) (pb.CoordinatorClient, string) {
	t.Helper()
	server := grpc.NewServer()
	pb.RegisterCoordinatorServer(server, cluster.NewCoordinator(tables, time.Minute))
	conn, _ := serve(t, server)
	c := pb.NewCoordinatorClient(conn)
	parent := t.TempDir()
	for i := range 4 {
		store, err := shuffle.New(parent)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { store.Close() })
		s := grpc.NewServer(options...)
		pb.RegisterWorkerServer(s, &cluster.Worker{Tables: tables, Shuffle: store})
		_, port := serve(t, s)
		if _, err := c.Register(t.Context(), &pb.Registration{Id: fmt.Sprint(i), Port: uint32(port), Instance: "start"}); err != nil {
			t.Fatal(err)
		}
	}
	return c, parent
}

func assertClean(t *testing.T, parent string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		paths, err := filepath.Glob(filepath.Join(parent, "queryfleet-*", "*"))
		if err != nil {
			t.Fatal(err)
		}
		if len(paths) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("shuffle directories left behind: %v", paths)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestDistributedQueries(t *testing.T) {
	tables := groupedTable(t, []int64{1, 2, 2}, []int64{8}, []int64{2, 3}, []int64{4, 7})
	c, parent := fleet(t, tables)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	tests := []struct{ sql, want string }{
		{"SELECT id FROM items LIMIT 5", "1,2,2,8,2"},
		{"SELECT id FROM items ORDER BY id DESC LIMIT 3", "8,7,4"},
		{"SELECT sum(id) FROM items", "29"},
		{"SELECT avg(id) FROM items", "3.625"},
		{"SELECT count(*) FROM items WHERE id>100", "0"},
		{"SELECT id FROM items WHERE id>100 GROUP BY id", ""},
		{"SELECT count(*) FROM items GROUP BY id ORDER BY id", "1,3,1,1,1,1"},
		{"SELECT count(*) FROM items a JOIN items b ON a.id=b.id", "14"},
		{"SELECT count(*) FROM items a JOIN items b ON a.id=b.id WHERE a.id+b.id>6", "3"},
	}
	var wg sync.WaitGroup
	for _, tc := range tests {
		wg.Go(func() {
			got, err := query(ctx, c, tc.sql)
			if err != nil || got != tc.want {
				t.Errorf("%s: got %q, %v, want %q", tc.sql, got, err, tc.want)
			}
		})
	}
	wg.Wait()
	snapshot, err := c.Status(ctx, &pb.Empty{})
	if err != nil {
		t.Fatal(err)
	}
	ids := map[string]bool{}
	for _, task := range snapshot.Tasks {
		if task.QueryId == "" || task.State != "succeeded" {
			t.Fatal(task)
		}
		ids[task.QueryId] = true
	}
	if len(ids) != len(tests) {
		t.Fatalf("got %d query IDs", len(ids))
	}
	assertClean(t, parent)
}

func TestDistributedHashJoin(t *testing.T) {
	groups := make([][]int64, 4)
	for i := range 20000 {
		groups[i%4] = append(groups[i%4], int64(i))
	}
	tables := groupedTable(t, groups...)
	// Keys are on different scan partitions on the two sides.
	tables["other"] = groupedTable(t, groups[1], groups[2], groups[3], groups[0])["items"]
	var mu sync.Mutex
	connections := map[string]map[string]bool{
		pb.Worker_Execute_FullMethodName: {},
		pb.Worker_Fetch_FullMethodName:   {},
	}
	count := grpc.StreamInterceptor(func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		p, _ := peer.FromContext(stream.Context())
		mu.Lock()
		connections[info.FullMethod][p.Addr.String()+"->"+p.LocalAddr.String()] = true
		mu.Unlock()
		return handler(srv, stream)
	})
	c, parent := fleet(t, tables, count)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	got, err := query(ctx, c, "SELECT count(*) FROM items a JOIN other b ON a.id=b.id")
	if err != nil || got != "20000" {
		t.Fatalf("join got %q, %v", got, err)
	}
	snapshot, err := c.Status(ctx, &pb.Empty{})
	if err != nil {
		t.Fatal(err)
	}
	var shuffled int
	var remote int64
	for _, task := range snapshot.Tasks {
		if task.Exchange == pb.Exchange_HASH && task.Report.ShuffleBytes > 0 {
			shuffled++
		}
		if task.Exchange == pb.Exchange_GATHER {
			remote += task.Report.RemoteRows
		}
	}
	if shuffled != 8 || remote == 0 {
		t.Fatalf("hash producers %d, cross-worker join rows %d", shuffled, remote)
	}
	// Both join sides and the gather use the same four-by-four peer mesh.
	mu.Lock()
	defer mu.Unlock()
	if n := len(connections[pb.Worker_Execute_FullMethodName]); n != 4 {
		t.Fatalf("expected one coordinator connection per worker, got %d", n)
	}
	if n := len(connections[pb.Worker_Fetch_FullMethodName]); n != 16 {
		t.Fatalf("expected one connection per worker pair, got %d", n)
	}
	assertClean(t, parent)
}

func TestInterruptedShuffle(t *testing.T) {
	for _, mode := range []string{"failure", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			tables := groupedTable(t, []int64{1}, []int64{2}, []int64{3}, []int64{4})
			started := make(chan struct{}, 1)
			interceptor := grpc.StreamInterceptor(func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
				if info.FullMethod != pb.Worker_Fetch_FullMethodName {
					return handler(srv, stream)
				}
				if mode == "failure" {
					return status.Error(codes.DataLoss, "injected fetch failure")
				}
				select {
				case started <- struct{}{}:
				default:
				}
				<-stream.Context().Done()
				return stream.Context().Err()
			})
			c, parent := fleet(t, tables, interceptor)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			result := make(chan error, 1)
			go func() { _, err := query(ctx, c, "SELECT sum(id) FROM items"); result <- err }()
			if mode == "cancel" {
				select {
				case <-started:
					cancel()
				case <-ctx.Done():
					t.Fatal("fetch never started")
				}
			}
			err := <-result
			if err == nil || mode == "failure" && !strings.Contains(err.Error(), "injected fetch failure") {
				t.Fatalf("query returned %v", err)
			}
			waitStatus(t, c, func(s *pb.ClusterStatus) bool {
				for _, worker := range s.Workers {
					if worker.Busy {
						return false
					}
				}
				return len(s.Tasks) == 5 && (s.Tasks[4].State == "canceled" || s.Tasks[4].State == "failed")
			})
			assertClean(t, parent)
		})
	}
}
