// Package scheduler assigns stage partitions to registered workers.
package scheduler

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"sync"
	"time"

	pb "queryfleet/internal/rpcpb"
)

var ErrNoWorkers = errors.New("no live workers")

type Worker struct {
	ID, Address string
	Busy        bool
	LastSeen    time.Time
	lease       *lease
}

type Spec struct {
	QueryID                     string
	StageID, Partition, Attempt uint32
	Exchange                    pb.Exchange
}

type Task struct {
	Spec
	ID, WorkerID, Address    string
	ShuffleBytes, RemoteRows int64
	State, Error             string
	lease                    *lease
}

const historyLimit = 128

type Scheduler struct {
	mu      sync.Mutex
	ttl     time.Duration
	workers []Worker // Rotate each assigned worker to the back.
	serial  uint64
	active  []*Task // In submission order, for FIFO admission.
	history []Task
	changed chan struct{}
}

func New(ttl time.Duration) *Scheduler {
	if ttl <= 0 {
		ttl = 10 * time.Second
	}
	return &Scheduler{ttl: ttl, changed: make(chan struct{})}
}

// Capturing changed under the lock prevents a waiter from missing a completion.
func (s *Scheduler) signal() {
	close(s.changed)
	s.changed = make(chan struct{})
}

// Acquire waits for a slot only while the cluster has live workers. The
// caller must Finish a successful acquisition even if the RPC fails.
func (s *Scheduler) Acquire(ctx context.Context, spec Spec) (Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.serial++
	t := &Task{Spec: spec, ID: strconv.FormatUint(s.serial, 10), State: "queued"}
	s.active = append(s.active, t)
	for {
		s.expire(time.Now())
		err := ctx.Err()
		if err == nil && len(s.workers) == 0 {
			err = ErrNoWorkers
		}
		if err != nil {
			s.complete(t, err)
			return *t, err
		}
		if s.assign(t) {
			s.signal() // The next waiter may have another idle slot.
			return *t, nil
		}
		changed := s.changed
		s.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-changed:
		}
		s.mu.Lock()
	}
}

func (s *Scheduler) assign(t *Task) bool {
	for _, other := range s.active {
		if other == t {
			break
		}
		if other.State == "queued" {
			return false
		}
	}
	for i, w := range s.workers {
		if w.Busy {
			continue
		}
		w.Busy = true
		s.workers = append(slices.Delete(s.workers, i, i+1), w)
		t.WorkerID, t.Address, t.State, t.lease = w.ID, w.Address, "running", w.lease
		return true
	}
	return false
}

func (s *Scheduler) Finish(task Task, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, t := range s.active {
		if t.ID == task.ID && t.State == "running" {
			t.ShuffleBytes, t.RemoteRows = task.ShuffleBytes, task.RemoteRows
			for i, w := range s.workers {
				if w.ID == t.WorkerID {
					s.workers[i].Busy = false
				}
			}
			s.complete(t, err)
			return
		}
	}
}

func (s *Scheduler) complete(t *Task, err error) {
	t.State = "succeeded"
	if err != nil {
		t.State, t.Error = "failed", err.Error()
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			t.State = "canceled"
		}
	}
	i := slices.Index(s.active, t)
	s.active = slices.Delete(s.active, i, i+1)
	s.history = append(s.history, *t)
	if len(s.history) > historyLimit {
		s.history = s.history[1:]
	}
	s.signal()
}

func (s *Scheduler) Snapshot() ([]Worker, []Task) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expire(time.Now())
	tasks := slices.Clone(s.history)
	for _, t := range s.active {
		tasks = append(tasks, *t)
	}
	return slices.Clone(s.workers), tasks
}
