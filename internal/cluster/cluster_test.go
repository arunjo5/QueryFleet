package cluster_test

import (
	"bytes"
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"queryfleet/internal/cluster"
	"queryfleet/internal/execution"
	"queryfleet/internal/rpcpb"
)

func table(t *testing.T, id int64) execution.Tables {
	t.Helper()
	return groupedTable(t, []int64{id})
}

func groupedTable(t *testing.T, groups ...[]int64) execution.Tables {
	t.Helper()
	root := t.TempDir()
	dir := filepath.Join(root, "items")
	if err := os.Mkdir(dir, 0700); err != nil {
		t.Fatal(err)
	}
	schema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer b.Release()
	var data bytes.Buffer
	writer, err := pqarrow.NewFileWriter(schema, &data, nil, pqarrow.DefaultWriterProps())
	if err != nil {
		t.Fatal(err)
	}
	for _, group := range groups {
		b.Field(0).(*array.Int64Builder).AppendValues(group, nil)
		record := b.NewRecordBatch()
		err := writer.Write(record)
		record.Release()
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "part.parquet"), data.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	tables, err := cluster.Tables(root)
	if err != nil {
		t.Fatal(err)
	}
	return tables
}

func serve(t *testing.T, s *grpc.Server) (*grpc.ClientConn, int) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cluster.Serve(t.Context(), s, listener) }()
	t.Cleanup(func() {
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	conn, err := cluster.Dial(listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn, listener.Addr().(*net.TCPAddr).Port
}

func coordinator(t *testing.T, ttl time.Duration) rpcpb.CoordinatorClient {
	t.Helper()
	server := grpc.NewServer()
	rpcpb.RegisterCoordinatorServer(server, cluster.NewCoordinator(table(t, 99), ttl))
	conn, _ := serve(t, server)
	return rpcpb.NewCoordinatorClient(conn)
}

func waitStatus(t *testing.T, c rpcpb.CoordinatorClient, ready func(*rpcpb.ClusterStatus) bool) *rpcpb.ClusterStatus {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var last *rpcpb.ClusterStatus
	for {
		s, err := c.Status(ctx, &rpcpb.Empty{})
		if err != nil {
			t.Fatalf("status: %v, last response: %v", err, last)
		}
		if ready(s) {
			return s
		}
		last = s
		time.Sleep(5 * time.Millisecond)
	}
}

func query(ctx context.Context, c rpcpb.CoordinatorClient, sql string) (string, error) {
	op, err := cluster.Query(ctx, c, sql)
	if err != nil {
		return "", err
	}
	defer op.Close()
	var rows []string
	for {
		b, err := op.Next(ctx)
		if err == io.EOF {
			return strings.Join(rows, ","), nil
		}
		if err != nil {
			return "", err
		}
		for i := range int(b.NumRows()) {
			rows = append(rows, b.Column(0).ValueStr(i))
		}
		b.Release()
	}
}

func TestRemoteDispatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	c := coordinator(t, time.Minute)
	for sql, want := range map[string]codes.Code{
		"SELECT id FROM items":   codes.Unavailable,
		"SELECT FROM":            codes.InvalidArgument,
		"SELECT id FROM missing": codes.InvalidArgument,
	} {
		if _, err := query(ctx, c, sql); status.Code(err) != want {
			t.Errorf("%q: %v, want %s", sql, err, want)
		}
	}
	if _, err := c.Register(ctx, &rpcpb.Registration{Id: "bad", Port: 65536, Instance: "start"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("invalid registration: %v", err)
	}
	if _, err := c.Register(ctx, &rpcpb.Registration{Id: "missing-instance", Port: 50052}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("missing instance ID: %v", err)
	}

	// Same schema, different data. Local fallback would return 99.
	for i, name := range []string{"one", "two"} {
		s := grpc.NewServer()
		rpcpb.RegisterWorkerServer(s, &cluster.Worker{Tables: table(t, int64(i))})
		conn, port := serve(t, s)
		stream, err := rpcpb.NewWorkerClient(conn).Execute(ctx, &rpcpb.TaskRequest{TaskId: "missing-plan"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := stream.Recv(); status.Code(err) != codes.InvalidArgument {
			t.Errorf("missing plan: %v", err)
		}
		if _, err := c.Register(ctx, &rpcpb.Registration{Id: name, Port: uint32(port), Instance: "start"}); err != nil {
			t.Fatal(err)
		}
	}
	for _, want := range []string{"0", "1"} {
		if got, err := query(ctx, c, "SELECT sum(id) AS n FROM items"); err != nil || got != want {
			t.Fatalf("got %q, %v, want %s", got, err, want)
		}
	}
	if _, err := query(ctx, c, "SELECT 100/id FROM items"); err == nil || !strings.Contains(err.Error(), "division by zero") {
		t.Fatalf("worker error: %v", err)
	}
	s := waitStatus(t, c, func(s *rpcpb.ClusterStatus) bool {
		return len(s.Tasks) >= 3 && s.Tasks[len(s.Tasks)-1].State == "failed"
	})
	tasks := s.Tasks[len(s.Tasks)-3:]
	for i, worker := range []string{"one", "two", "one"} {
		task := tasks[i]
		if task.Id == "" || task.Partition != 0 || task.WorkerId != worker || (i < 2 && task.State != "succeeded") || (i == 2 && task.Error == "") {
			t.Fatal(s)
		}
	}
}

func TestHeartbeatExpiry(t *testing.T) {
	c := coordinator(t, 250*time.Millisecond)
	s := grpc.NewServer()
	rpcpb.RegisterWorkerServer(s, &cluster.Worker{Tables: table(t, 1)})
	_, port := serve(t, s)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go cluster.Maintain(ctx, c, "active", port, 20*time.Millisecond)
	first := waitStatus(t, c, func(s *rpcpb.ClusterStatus) bool { return len(s.Workers) == 1 })
	waitStatus(t, c, func(s *rpcpb.ClusterStatus) bool {
		return len(s.Workers) == 1 && s.Workers[0].LastSeenUnixMs > first.Workers[0].LastSeenUnixMs
	})
	cancel()
	waitStatus(t, c, func(s *rpcpb.ClusterStatus) bool { return len(s.Workers) == 0 })
	if _, err := c.Heartbeat(t.Context(), &rpcpb.WorkerID{Id: "active"}); status.Code(err) != codes.NotFound {
		t.Fatalf("expired heartbeat: %v", err)
	}
}

func TestCancelRunningTask(t *testing.T) {
	c := coordinator(t, time.Minute)
	started, stopped := make(chan struct{}), make(chan struct{})
	s := grpc.NewServer(grpc.StreamInterceptor(func(_ any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, _ grpc.StreamHandler) error {
		close(started)
		<-stream.Context().Done()
		close(stopped)
		return stream.Context().Err()
	}))
	rpcpb.RegisterWorkerServer(s, &cluster.Worker{Tables: table(t, 1)})
	_, port := serve(t, s)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if _, err := c.Register(ctx, &rpcpb.Registration{Id: "blocked", Port: uint32(port), Instance: "start"}); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { _, err := query(ctx, c, "SELECT id FROM items"); done <- err }()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("worker never received the task")
	}
	waitStatus(t, c, func(s *rpcpb.ClusterStatus) bool {
		return len(s.Tasks) == 1 && s.Tasks[0].State == "running" && len(s.Workers) == 1 && s.Workers[0].Busy
	})
	cancel()
	if err := <-done; err == nil {
		t.Fatal("canceled query succeeded")
	}
	waitStatus(t, c, func(s *rpcpb.ClusterStatus) bool {
		return len(s.Tasks) == 1 && s.Tasks[0].State == "canceled" && len(s.Workers) == 1 && !s.Workers[0].Busy
	})
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("worker RPC was not canceled")
	}
}
