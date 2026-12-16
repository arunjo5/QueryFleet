package integration_test

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"

	pb "queryfleet/internal/rpcpb"
)

func TestRandomRunning(t *testing.T) {
	tasks := []*pb.TaskInfo{
		{State: "succeeded", WorkerId: "a"},
		{State: "queued"},
		{State: "running", WorkerId: "b"},
		{State: "running", WorkerId: "c"},
	}
	rng := rand.New(rand.NewPCG(42, 0))
	if randomRunning(tasks[:2], rng) != nil {
		t.Fatal("selected a worker between stages")
	}
	reversed := slices.Clone(tasks)
	slices.Reverse(reversed)
	replay := rand.New(rand.NewPCG(42, 0))
	chosen := make(map[string]bool)
	for range 100 {
		victim := randomRunning(tasks, rng)
		if victim == nil || victim.State != "running" || randomRunning(reversed, replay) != victim {
			t.Fatalf("invalid or order-dependent choice: %v", victim)
		}
		chosen[victim.WorkerId] = true
	}
	if len(chosen) != 2 {
		t.Fatal("always killed the same worker")
	}
}

func TestRecoveryEvidence(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*pb.ClusterStatus)
		valid  bool
	}{
		{"interrupted", func(*pb.ClusterStatus) {}, true},
		{"lost output", func(s *pb.ClusterStatus) { s.Tasks[0].State = "succeeded" }, true},
		{"no retry", func(s *pb.ClusterStatus) { s.Tasks = s.Tasks[:1] }, false},
		{"client restart", func(s *pb.ClusterStatus) { s.Tasks[1].QueryId = "new" }, false},
		{"other stage", func(s *pb.ClusterStatus) { s.Tasks[1].StageId++ }, false},
		{"other partition", func(s *pb.ClusterStatus) { s.Tasks[1].Partition++ }, false},
		{"same attempt", func(s *pb.ClusterStatus) { s.Tasks[1].Attempt = 1 }, false},
		{"failed retry", func(s *pb.ClusterStatus) { s.Tasks[1].State = "failed" }, false},
		{"dead worker", func(s *pb.ClusterStatus) { s.Tasks[1].WorkerId = "w0" }, false},
		{"victim still present", func(s *pb.ClusterStatus) { s.Workers[0].Id = "w0" }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			task := func(id, worker, state string, attempt uint32) *pb.TaskInfo {
				return &pb.TaskInfo{Id: id, WorkerId: worker, State: state, QueryId: "q", StageId: 2,
					Partition: 3, Attempt: attempt, Exchange: pb.Exchange_HASH, Report: &pb.TaskReport{ShuffleBytes: 512}}
			}
			end := &pb.ClusterStatus{Tasks: []*pb.TaskInfo{task("1", "w0", "failed", 1), task("2", "w1", "succeeded", 2)}}
			for i := 1; i < chaosWorkers; i++ {
				end.Workers = append(end.Workers, &pb.WorkerInfo{Id: fmt.Sprintf("w%d", i)})
			}
			tc.change(end)
			_, _, err := recoveryEvidence(end, task("1", "w0", "running", 1))
			if (err == nil) != tc.valid {
				t.Fatalf("valid=%v, got error %v", tc.valid, err)
			}
		})
	}
}
