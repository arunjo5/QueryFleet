package cluster_test

import (
	"context"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"queryfleet/internal/cluster"
	pb "queryfleet/internal/rpcpb"
)

type fetchStream struct {
	grpc.ServerStream
	fail func(*pb.Block) error
}

func (f *fetchStream) RecvMsg(msg any) error {
	if err := f.ServerStream.RecvMsg(msg); err != nil {
		return err
	}
	return f.fail(msg.(*pb.Block))
}

func interceptFetch(fail func(*pb.Block) error) grpc.ServerOption {
	return grpc.StreamInterceptor(func(server any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if info.FullMethod == pb.Worker_Fetch_FullMethodName {
			stream = &fetchStream{stream, fail}
		}
		return handler(server, stream)
	})
}

func TestRepairNestedShuffle(t *testing.T) {
	tables := groupedTable(t, []int64{1, 2}, []int64{2}, []int64{3}, []int64{4})
	var lost atomic.Bool
	c, parent := fleet(t, tables, interceptFetch(func(b *pb.Block) error {
		if b.StageId == 2 && b.Partition == 2 && b.Attempt == 1 {
			lost.Store(true)
			return status.Error(codes.NotFound, "lost reducer output")
		}
		if lost.Load() && b.StageId == 1 && b.Partition == 1 && b.Attempt == 1 {
			return status.Error(codes.NotFound, "lost scan output")
		}
		return nil
	}))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	got, err := query(ctx, c, "SELECT id FROM items GROUP BY id ORDER BY id")
	if err != nil || got != "1,2,3,4" {
		t.Fatalf("got %q, %v", got, err)
	}
	s, err := c.Status(ctx, &pb.Empty{})
	if err != nil {
		t.Fatal(err)
	}
	if len(s.Workers) != 4 || len(s.Tasks) != 13 {
		t.Fatal(s)
	}
	for _, task := range s.Tasks {
		want := uint32(1)
		switch {
		case task.StageId == 1 && task.Partition == 1:
			want = 2
		case task.StageId == 2 && task.Partition == 2:
			want = 3
		case task.StageId == 3:
			want = 2
		}
		// A producer can succeed before its file is lost. Only its reader fails.
		failed := task.StageId == 2 && task.Partition == 2 && task.Attempt == 2 ||
			task.StageId == 3 && task.Attempt == 1
		if task.Attempt > want || (task.State == "failed") != failed {
			t.Fatal(task)
		}
	}
	assertClean(t, parent)
}

func TestLostBroadcastProducer(t *testing.T) {
	tables := groupedTable(t, []int64{1, 2}, []int64{2}, []int64{3}, []int64{4})
	c, parent := fleet(t, tables, interceptFetch(func(b *pb.Block) error {
		if b.StageId == 1 && b.Attempt == 1 {
			return status.Error(codes.Unavailable, "producer disconnected")
		}
		return nil
	}))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	got, err := query(ctx, c, "SELECT count(*) FROM items a JOIN items b ON a.id=b.id")
	if err != nil || got != "7" {
		t.Fatalf("got %q, %v", got, err)
	}
	s, err := c.Status(ctx, &pb.Empty{})
	if err != nil {
		t.Fatal(err)
	}
	broadcasts := 0
	for _, task := range s.Tasks {
		if task.Exchange == pb.Exchange_BROADCAST {
			broadcasts++
		}
	}
	if len(s.Workers) != 3 || broadcasts != 2 {
		t.Fatal(s)
	}
	for _, w := range s.Workers {
		if w.Id == s.Tasks[0].WorkerId {
			t.Fatalf("evicted reader instead of producer: %v", s)
		}
	}
	assertClean(t, parent)
}

func TestMissingBlockRetryLimit(t *testing.T) {
	tables := groupedTable(t, []int64{1}, []int64{2}, []int64{3}, []int64{4})
	c, parent := fleet(t, tables, interceptFetch(func(*pb.Block) error {
		return status.Error(codes.NotFound, "persistent missing block")
	}))
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	_, err := query(ctx, c, "SELECT sum(id) FROM items")
	if status.Code(err) != codes.Unavailable || !strings.Contains(err.Error(), "exhausted 4 attempts") {
		t.Fatal(err)
	}
	assertClean(t, parent)
}

type interruptedResult struct {
	grpc.ServerStream
	sent    *atomic.Bool
	release <-chan struct{}
}

func (s *interruptedResult) SendMsg(msg any) error {
	if err := s.ServerStream.SendMsg(msg); err != nil {
		return err
	}
	if len(msg.(*pb.ResultChunk).Data) > 0 && s.sent.CompareAndSwap(false, true) {
		select {
		case <-s.release:
			return status.Error(codes.Unavailable, "result worker disconnected")
		case <-s.Context().Done():
			return s.Context().Err()
		}
	}
	return nil
}

func TestResumeStreamAfterFirstBatch(t *testing.T) {
	tables := groupedTable(t, []int64{1}, []int64{2}, []int64{3}, []int64{4})
	var sent atomic.Bool
	release := make(chan struct{})
	interceptor := grpc.StreamInterceptor(func(server any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if info.FullMethod == pb.Worker_Execute_FullMethodName {
			stream = &interruptedResult{stream, &sent, release}
		}
		return handler(server, stream)
	})
	c, parent := fleet(t, tables, interceptor)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	op, err := cluster.Query(ctx, c, "SELECT id FROM items")
	if err != nil {
		t.Fatal(err)
	}
	defer op.Close()
	var rows []string
	for {
		b, err := op.Next(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) == 0 {
			close(release)
		}
		for i := range int(b.NumRows()) {
			rows = append(rows, b.Column(0).ValueStr(i))
		}
		b.Release()
	}
	if strings.Join(rows, ",") != "1,2,3,4" {
		t.Fatal(rows)
	}
	s, err := c.Status(ctx, &pb.Empty{})
	if err != nil {
		t.Fatal(err)
	}
	last := s.Tasks[len(s.Tasks)-1]
	if !sent.Load() || last.Exchange != pb.Exchange_RETURN || last.Attempt != 2 || last.State != "succeeded" {
		t.Fatal(s)
	}
	assertClean(t, parent)
}

func TestHeartbeatLossWhileExecuting(t *testing.T) {
	c := coordinator(t, 300*time.Millisecond)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	stopped := make(chan struct{})
	stalled := grpc.NewServer(grpc.StreamInterceptor(func(_ any, stream grpc.ServerStream, _ *grpc.StreamServerInfo, _ grpc.StreamHandler) error {
		<-stream.Context().Done()
		close(stopped)
		return stream.Context().Err()
	}))
	pb.RegisterWorkerServer(stalled, &cluster.Worker{})
	_, port := serve(t, stalled)
	if _, err := c.Register(ctx, &pb.Registration{Id: "stalled", Port: uint32(port), Instance: "start"}); err != nil {
		t.Fatal(err)
	}
	healthy := grpc.NewServer()
	pb.RegisterWorkerServer(healthy, &cluster.Worker{Tables: table(t, 5)})
	_, livePort := serve(t, healthy)
	go cluster.Maintain(ctx, c, "live", livePort, 30*time.Millisecond)
	waitStatus(t, c, func(s *pb.ClusterStatus) bool { return len(s.Workers) == 2 })
	got, err := query(ctx, c, "SELECT id FROM items")
	if err != nil || got != "5" {
		t.Fatalf("got %q, %v", got, err)
	}
	select {
	case <-stopped:
	case <-ctx.Done():
		t.Fatal("stale RPC never stopped")
	}
}
