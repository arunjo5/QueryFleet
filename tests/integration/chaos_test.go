package integration_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"queryfleet/internal/cluster"
	pb "queryfleet/internal/rpcpb"
)

const chaosWorkers = 8

func TestTPCHChaos(t *testing.T) {
	root, binary := os.Getenv("QUERYFLEET_SF1"), os.Getenv("QUERYFLEET_CHAOS_WORKER")
	if root == "" || binary == "" {
		t.Skip("run ./scripts/test-tpch.sh --chaos")
	}
	seed, err := strconv.ParseUint(os.Getenv("QUERYFLEET_CHAOS_SEED"), 10, 64)
	if err != nil {
		t.Fatal("expected an unsigned integer seed")
	}
	runs, err := strconv.Atoi(os.Getenv("QUERYFLEET_CHAOS_RUNS"))
	if err != nil || runs < 1 {
		t.Fatal("expected a positive number of trials")
	}
	answers := sf1Answers(t, root)
	dir := filepath.Join(root, "tpch-sf1")
	log, err := os.CreateTemp(root, "chaos-sf1-*.csv")
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := log.Close(); err != nil {
			t.Error(err)
		}
	}()
	t.Logf("seed=%d workers=%d runs per query=%d results=%s", seed, chaosWorkers, runs, log.Name())
	if _, err := fmt.Fprintln(log, "query,trial,seed,workers,delay_us,kill_us,query_id,worker,stage,partition,exchange,original_state,retry_attempt,retry_worker,rows,verdict"); err != nil {
		t.Fatal(err)
	}
	for i, name := range tpchQueries {
		want := answers[name]
		var window time.Duration
		if !t.Run(name+"/control", func(t *testing.T) {
			window = measureWindow(t, binary, dir, want)
		}) {
			return
		}
		rng := rand.New(rand.NewPCG(seed, uint64(i)))
		for trial := 1; trial <= runs; trial++ {
			ok := t.Run(fmt.Sprintf("%s/%03d", name, trial), func(t *testing.T) {
				r := trialResult{delay: time.Duration(rng.Int64N(int64(window)))}
				defer r.record(t, log, name, trial, seed)
				ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
				defer cancel()
				f := recoveryFleet(t, ctx, binary, dir, chaosWorkers)
				start := time.Now()
				end := f.interrupt(t, ctx, want, r.delay, func(tasks []*pb.TaskInfo) *pb.TaskInfo {
					r.victim = randomRunning(tasks, rng)
					r.elapsed = time.Since(start)
					return r.victim
				})
				original, retry, err := recoveryEvidence(end, r.victim)
				if err != nil {
					t.Fatal(err)
				}
				r.victim, r.retry, r.rows = original, retry, len(want.Rows)
			})
			if !ok {
				return
			}
		}
		t.Logf("%s: %d/%d worker kills recovered and matched DuckDB", name, runs, runs)
	}
}

type trialResult struct {
	delay, elapsed time.Duration
	victim, retry  *pb.TaskInfo
	rows           int
}

func (r *trialResult) record(t *testing.T, log *os.File, name string, trial int, seed uint64) {
	t.Helper()
	verdict := "FAIL"
	if !t.Failed() && r.retry != nil {
		verdict = "PASS"
	}
	_, err := fmt.Fprintf(log, "%s,%d,%d,%d,%d,%d,%s,%s,%d,%d,%s,%s,%d,%s,%d,%s\n",
		name, trial, seed, chaosWorkers, r.delay.Microseconds(), r.elapsed.Microseconds(),
		r.victim.GetQueryId(), r.victim.GetWorkerId(), r.victim.GetStageId(), r.victim.GetPartition(),
		r.victim.GetExchange(), r.victim.GetState(), r.retry.GetAttempt(), r.retry.GetWorkerId(), r.rows, verdict)
	if err != nil {
		t.Error(err)
	}
}

// Measure the time to the first result on this machine. Leave headroom for
// faster executions so the timer fires while the query is still running.
func measureWindow(t *testing.T, binary, dir string, want answer) time.Duration {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	f := recoveryFleet(t, ctx, binary, dir, chaosWorkers)
	shortest := time.Duration(1<<63 - 1)
	for range 3 {
		start := time.Now()
		op, err := cluster.Query(ctx, f.client, want.SQL)
		if err != nil {
			t.Fatal(err)
		}
		shortest = min(shortest, time.Since(start))
		checkResults(t, op, want)
	}
	return shortest * 4 / 5
}

func randomRunning(tasks []*pb.TaskInfo, rng *rand.Rand) *pb.TaskInfo {
	var active []*pb.TaskInfo
	for _, task := range tasks {
		if task.State == "running" {
			active = append(active, task)
		}
	}
	if len(active) == 0 {
		return nil
	}
	slices.SortFunc(active, func(a, b *pb.TaskInfo) int { return strings.Compare(a.WorkerId, b.WorkerId) })
	return active[rng.IntN(len(active))]
}

// A task can finish between Status and SIGKILL. Count that case only if a
// survivor actually had to rebuild the lost output for the same request.
func recoveryEvidence(end *pb.ClusterStatus, victim *pb.TaskInfo) (*pb.TaskInfo, *pb.TaskInfo, error) {
	if len(end.Workers) != chaosWorkers-1 {
		return nil, nil, fmt.Errorf("expected one lost worker, got %d survivors", len(end.Workers))
	}
	survivors := make(map[string]bool)
	for _, w := range end.Workers {
		if w.Id == victim.WorkerId || w.Busy {
			return nil, nil, fmt.Errorf("unexpected live worker: %v", w)
		}
		survivors[w.Id] = true
	}
	var original, retry *pb.TaskInfo
	for _, task := range end.Tasks {
		if task.QueryId != victim.QueryId {
			return nil, nil, fmt.Errorf("unexpected query ID %s", task.QueryId)
		}
		if task.Id == victim.Id {
			original = task
		}
		if task.StageId == victim.StageId && task.Partition == victim.Partition &&
			task.Attempt > victim.Attempt && task.State == "succeeded" && survivors[task.WorkerId] {
			retry = task
		}
	}
	if original == nil || retry == nil || (original.State != "failed" && original.State != "succeeded") {
		return nil, nil, fmt.Errorf("no recovery for victim %v; original=%v retry=%v", victim, original, retry)
	}
	return original, retry, nil
}
