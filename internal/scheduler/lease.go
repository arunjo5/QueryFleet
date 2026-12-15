package scheduler

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

var ErrWorkerLost = errors.New("worker lease lost")

// Each registration lifetime owns a distinct lease, even if a restarted
// process reuses the same worker ID and TCP port.
type lease struct {
	instance string
	ctx      context.Context
	cancel   context.CancelFunc
	timer    *time.Timer
}

func (t Task) Lost() bool { return t.lease == nil || t.lease.ctx.Err() != nil }

// Watch also interrupts a blocked Fetch if its producer stops heartbeating.
func Watch(ctx context.Context, tasks []Task) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancelCause(ctx)
	stops := make(map[*lease]func() bool)
	for _, t := range tasks {
		if t.Lost() {
			cancel(ErrWorkerLost)
			break
		}
		if _, ok := stops[t.lease]; !ok {
			stops[t.lease] = context.AfterFunc(t.lease.ctx, func() { cancel(ErrWorkerLost) })
		}
	}
	return ctx, func() {
		for _, stop := range stops {
			stop()
		}
		cancel(nil)
	}
}

func (s *Scheduler) expire(now time.Time) {
	before := len(s.workers)
	s.workers = slices.DeleteFunc(s.workers, func(w Worker) bool {
		if w.lease.ctx.Err() == nil && now.Sub(w.LastSeen) < s.ttl {
			return false
		}
		w.lease.timer.Stop()
		w.lease.cancel()
		return true
	})
	if len(s.workers) != before {
		s.signal()
	}
}

// Discard only the registration that owned the failed RPC. A late error
// from a previous process must not evict its replacement.
func (s *Scheduler) Evict(t Task) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !t.Lost() {
		t.lease.cancel()
		s.expire(time.Now())
	}
}

func (s *Scheduler) Register(id, address, instance string) error {
	if strings.TrimSpace(id) == "" || strings.TrimSpace(address) == "" || strings.TrimSpace(instance) == "" {
		return errors.New("worker ID, address and instance required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	s.expire(now)
	for i, w := range s.workers {
		if w.ID == id && w.Address == address {
			if w.lease.instance == instance {
				s.workers[i].LastSeen = now
				w.lease.timer.Reset(s.ttl)
				return nil
			}
			w.lease.cancel()
			s.expire(now)
			break
		}
		if w.ID == id || w.Address == address {
			return fmt.Errorf("worker ID or address already registered by %q", w.ID)
		}
	}
	w := Worker{ID: id, Address: address, LastSeen: now}
	for _, t := range s.active {
		if t.State != "running" || (t.WorkerID != id && t.Address != address) {
			continue
		}
		if t.WorkerID != id || t.Address != address {
			return fmt.Errorf("worker ID or address still executing task %s", t.ID)
		}
		w.Busy = true
	}
	ctx, cancel := context.WithCancel(context.Background())
	w.lease = &lease{instance: instance, ctx: ctx, cancel: cancel}
	w.lease.timer = time.AfterFunc(s.ttl, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.expire(time.Now())
	})
	s.workers = append(s.workers, w)
	s.signal()
	return nil
}

func (s *Scheduler) Heartbeat(id, instance string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	s.expire(now)
	for i, w := range s.workers {
		if w.ID == id && w.lease.instance == instance {
			s.workers[i].LastSeen = now
			w.lease.timer.Reset(s.ttl)
			return true
		}
	}
	return false
}
