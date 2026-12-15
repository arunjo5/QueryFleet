package scheduler

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

func register(t *testing.T, s *Scheduler, id string) {
	t.Helper()
	if err := s.Register(id, id+":7000", "start"); err != nil {
		t.Fatal(err)
	}
}

func acquire(t *testing.T, s *Scheduler) Task {
	t.Helper()
	task, err := s.Acquire(t.Context(), Spec{})
	if err != nil || task.State != "running" || task.Partition != 0 || task.ID == "" {
		t.Fatalf("acquire: %+v, %v", task, err)
	}
	return task
}

func TestWorkerRotationAndTaskHistory(t *testing.T) {
	s := New(0)
	if s.Heartbeat("a", "start") {
		t.Fatal("unknown heartbeat accepted")
	}
	if _, err := s.Acquire(t.Context(), Spec{}); !errors.Is(err, ErrNoWorkers) {
		t.Fatal(err)
	}
	register(t, s, "a")
	register(t, s, "a")
	for _, bad := range [][2]string{{"", "a:1234"}, {"id", " "}, {"a", "duplicate:1234"}, {"duplicate", "a:7000"}} {
		if err := s.Register(bad[0], bad[1], "start"); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
	register(t, s, "b")
	for i := range historyLimit + 1 {
		task := acquire(t, s)
		want := []string{"a", "b"}[i%2]
		if task.WorkerID != want || task.Address != want+":7000" {
			t.Fatalf("worker rotation: %v", task)
		}
		s.Finish(task, nil)
	}
	workers, tasks := s.Snapshot()
	if len(workers) != 2 || len(tasks) != historyLimit || tasks[0].ID != "3" || tasks[0].State != "succeeded" {
		t.Fatal(workers, tasks)
	}
	workers[0].Busy = true
	tasks[0].State = "modified"
	workers, tasks = s.Snapshot()
	if workers[0].Busy || tasks[0].State != "succeeded" {
		t.Fatal("snapshot leaked mutable state")
	}
}

func TestWaiterCancellationAndFIFO(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := New(time.Minute)
		register(t, s, "a")
		first := acquire(t, s)
		type result struct {
			task Task
			err  error
		}
		queue := func(ctx context.Context) <-chan result {
			ch := make(chan result, 1)
			go func() { task, err := s.Acquire(ctx, Spec{}); ch <- result{task, err} }()
			synctest.Wait()
			return ch
		}
		ctx, cancel := context.WithCancel(t.Context())
		canceled := queue(ctx)
		next, last := queue(t.Context()), queue(t.Context())
		_, tasks := s.Snapshot()
		if len(tasks) != 4 || tasks[1].State != "queued" || tasks[2].WorkerID != "" {
			t.Fatal(tasks)
		}
		cancel()
		if r := <-canceled; !errors.Is(r.err, context.Canceled) || r.task.State != "canceled" {
			t.Fatal(r)
		}
		s.Finish(first, errors.New("rpc failed"))
		r := <-next
		if r.err != nil || r.task.ID != tasks[2].ID {
			t.Fatal(r)
		}
		s.Finish(first, nil)
		synctest.Wait()
		workers, tasks := s.Snapshot()
		if !workers[0].Busy || tasks[1].State != "failed" || tasks[1].Error != "rpc failed" || tasks[3].State != "queued" {
			t.Fatal(workers, tasks)
		}
		register(t, s, "b")
		end := <-last
		if end.err != nil || end.task.WorkerID != "b" {
			t.Fatal(end)
		}
		s.Finish(r.task, context.DeadlineExceeded)
		s.Finish(end.task, nil)
		_, tasks = s.Snapshot()
		if tasks[2].State != "canceled" || tasks[3].State != "succeeded" {
			t.Fatal(tasks)
		}
	})
}

func TestLeaseExpiryAndReregistration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := New(10 * time.Second)
		register(t, s, "a")
		first := acquire(t, s)
		time.Sleep(8 * time.Second)
		if !s.Heartbeat("a", "start") {
			t.Fatal("live heartbeat rejected")
		}
		time.Sleep(2 * time.Second)
		w, _ := s.Snapshot()
		if len(w) != 1 || time.Since(w[0].LastSeen) != 2*time.Second {
			t.Fatal(w)
		}
		// Time advances automatically while Acquire is blocked in synctest.
		if _, err := s.Acquire(t.Context(), Spec{}); !errors.Is(err, ErrNoWorkers) {
			t.Fatal(err)
		}
		if s.Heartbeat("a", "start") {
			t.Fatal("expired registration renewed by heartbeat")
		}
		if err := s.Register("other", "a:7000", "start"); err == nil {
			t.Fatal("duplicated an active address")
		}
		register(t, s, "a")
		w, _ = s.Snapshot()
		if len(w) != 1 || !w[0].Busy {
			t.Fatal("lost reservation", w)
		}
		s.Finish(first, nil)
		s.Finish(acquire(t, s), nil)
		time.Sleep(10 * time.Second)
		if workers, _ := s.Snapshot(); len(workers) > 0 {
			t.Fatal(workers)
		}
	})
}

func TestLeaseCancelsInFlightRPC(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := New(10 * time.Second)
		register(t, s, "producer")
		register(t, s, "consumer")
		producer := acquire(t, s)
		s.Finish(producer, nil)
		consumer := acquire(t, s)
		ctx, stop := Watch(t.Context(), []Task{consumer, producer})
		defer stop()
		time.Sleep(8 * time.Second)
		if !s.Heartbeat("consumer", "start") {
			t.Fatal("lease did not renew")
		}
		<-ctx.Done()
		if !errors.Is(context.Cause(ctx), ErrWorkerLost) || !producer.Lost() || consumer.Lost() {
			t.Fatal(context.Cause(ctx))
		}
		s.Finish(consumer, ErrWorkerLost)
	})
}

func TestReplacementFencesOldAttempts(t *testing.T) {
	s := New(time.Minute)
	register(t, s, "a")
	first := acquire(t, s)
	if err := s.Register("a", "a:7000", "restart"); err != nil {
		t.Fatal(err)
	}
	if !first.Lost() || s.Heartbeat("a", "start") {
		t.Fatal("old instance is still live")
	}
	s.Finish(first, ErrWorkerLost)
	next := acquire(t, s)
	s.Evict(first)
	if next.Lost() || !s.Heartbeat("a", "restart") {
		t.Fatal("late failure evicted new instance")
	}
	s.Evict(next)
	s.Finish(next, ErrWorkerLost)
	if _, err := s.Acquire(t.Context(), Spec{}); !errors.Is(err, ErrNoWorkers) {
		t.Fatal(err)
	}
}
