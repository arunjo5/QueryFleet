package integration_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"syscall"
	"testing"
	"time"

	"google.golang.org/grpc"

	"queryfleet/internal/cluster"
	"queryfleet/internal/operator"
	pb "queryfleet/internal/rpcpb"
)

type fleet struct {
	client  pb.CoordinatorClient
	workers map[string]*exec.Cmd
}

func recoveryFleet(t *testing.T, ctx context.Context, binary, root string, size int) fleet {
	t.Helper()
	tables, err := cluster.Tables(root)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := grpc.NewServer()
	pb.RegisterCoordinatorServer(s, cluster.NewCoordinator(tables, 10*time.Second))
	go s.Serve(listener)
	t.Cleanup(s.Stop)
	addr := listener.Addr().String()
	conn, err := cluster.Dial(addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	c := pb.NewCoordinatorClient(conn)
	workers := make(map[string]*exec.Cmd, size)
	for i := range size {
		id := fmt.Sprintf("worker-%d", i)
		cmd := exec.CommandContext(t.Context(), binary, "-listen", "127.0.0.1:0",
			"-coordinator", addr, "-id", id, "-data", root, "-shuffle-dir", t.TempDir())
		cmd.Cancel = func() error { return cmd.Process.Signal(os.Interrupt) }
		cmd.WaitDelay = 5 * time.Second
		cmd.Stderr = os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		workers[id] = cmd
		t.Cleanup(func() {
			if cmd.ProcessState == nil {
				cmd.Wait()
			}
		})
	}
	for {
		snapshot, err := c.Status(ctx, &pb.Empty{})
		if err != nil {
			t.Fatal(err)
		}
		if len(snapshot.Workers) == len(workers) {
			return fleet{c, workers}
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// For joins, kill a worker that owns both an active task and an earlier output.
func recoveryTarget(tasks []*pb.TaskInfo, stage uint32) (victim, output *pb.TaskInfo) {
	outputs := make(map[string]*pb.TaskInfo)
	for _, task := range tasks {
		if task.StageId == 1 && task.State == "succeeded" && task.GetReport().GetShuffleBytes() > 0 {
			outputs[task.WorkerId] = task
		}
	}
	for _, task := range tasks {
		if task.StageId == stage && task.State == "running" && (stage == 1 || outputs[task.WorkerId] != nil) {
			return task, outputs[task.WorkerId]
		}
	}
	return nil, nil
}

func (f fleet) interrupt(t *testing.T, ctx context.Context, want answer, delay time.Duration, choose func([]*pb.TaskInfo) *pb.TaskInfo) *pb.ClusterStatus {
	t.Helper()
	type result struct {
		op  operator.Operator
		err error
	}
	done := make(chan result, 1)
	go func() { op, err := cluster.Query(ctx, f.client, want.SQL); done <- result{op, err} }()
	var victim *pb.TaskInfo
	poll := time.NewTimer(delay)
	defer poll.Stop()
	for victim == nil {
		select {
		case r := <-done:
			if r.op != nil {
				r.op.Close()
			}
			t.Fatalf("query returned before kill: %v", r.err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-poll.C:
		}
		snapshot, err := f.client.Status(ctx, &pb.Empty{})
		if err != nil {
			t.Fatal(err)
		}
		victim = choose(snapshot.Tasks)
		if victim == nil {
			poll.Reset(time.Millisecond)
		}
	}
	cmd := f.workers[victim.WorkerId]
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err == nil || cmd.ProcessState == nil || cmd.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		t.Fatalf("expected SIGKILL for %s, got %v", victim.WorkerId, err)
	}
	t.Logf("killed %s during stage %d partition %d", victim.WorkerId, victim.StageId, victim.Partition)
	r := <-done
	if r.err != nil {
		t.Fatal(r.err)
	}
	checkResults(t, r.op, want)
	snapshot, err := f.client.Status(ctx, &pb.Empty{})
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func checkRecovery(t *testing.T, binary, root, name string, want answer) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	f := recoveryFleet(t, ctx, binary, root, 4)
	target := uint32(2)
	if name == "q1" || name == "q6" {
		target = 1
	}
	var victim, lostOutput *pb.TaskInfo
	snapshot := f.interrupt(t, ctx, want, 0, func(tasks []*pb.TaskInfo) *pb.TaskInfo {
		victim, lostOutput = recoveryTarget(tasks, target)
		return victim
	})
	var failed, retried, rebuilt bool
	for _, task := range snapshot.Tasks {
		if task.QueryId != victim.QueryId {
			t.Fatal("query restarted with a different ID")
		}
		if task.Id == victim.Id && task.State == "failed" {
			failed = true
		}
		if task.Attempt == 1 || task.State != "succeeded" {
			continue
		}
		if task.WorkerId == victim.WorkerId {
			t.Fatalf("retry ran on the killed worker: %v", task)
		}
		switch {
		case task.StageId == target && task.Partition == victim.Partition:
			retried = true
		case lostOutput != nil && task.StageId == lostOutput.StageId && task.Partition == lostOutput.Partition:
			rebuilt = true
		default:
			t.Fatalf("unexpected partition recomputed: %v", task)
		}
	}
	if len(snapshot.Workers) != 3 || !failed || !retried || (target > 1 && !rebuilt) {
		t.Fatalf("missing recovery evidence: %v", snapshot)
	}
}
