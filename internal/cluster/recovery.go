package cluster

import (
	"context"
	"crypto/sha256"
	"errors"
	"slices"
	"sync"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "queryfleet/internal/rpcpb"
	"queryfleet/internal/scheduler"
)

const maxAttempts = 4

type partitionState struct {
	owner    scheduler.Task
	attempts uint32
}

type queryRun struct {
	id        string
	scheduler *scheduler.Scheduler
	plan      *pb.PhysicalPlan
	stages    []*pb.Stage
	outputs   [][]partitionState
	contacted map[string]string
	result    resultStream
}

func (q *queryRun) execute(ctx context.Context, send func(*pb.ResultChunk) error) error {
	q.result = resultStream{send: send, digest: sha256.New()}
	q.contacted = make(map[string]string)
	q.outputs = make([][]partitionState, len(q.stages))
	for i, stage := range q.stages {
		q.outputs[i] = make([]partitionState, stage.Partitions)
	}
	return q.ensure(ctx, q.stages[len(q.stages)-1])
}

// Walk upstream only when a partition needs work. An intact materialized
// result is still usable even if its own inputs have since disappeared.
func (q *queryRun) ensure(ctx context.Context, stage *pb.Stage) error {
	parts := q.outputs[stage.Id-1]
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var pending []uint32
		for i, part := range parts {
			if part.owner.ID != "" && (stage.Exchange == pb.Exchange_RETURN || !part.owner.Lost()) {
				continue
			}
			if part.attempts >= maxAttempts {
				return status.Errorf(codes.Unavailable, "stage %d partition %d exhausted %d attempts", stage.Id, i, maxAttempts)
			}
			pending = append(pending, uint32(i))
		}
		if len(pending) == 0 {
			return nil
		}
		inputs := []*pb.Input{stage.Source}
		for _, join := range stage.Joins {
			inputs = append(inputs, join.Right)
		}
		var producers []scheduler.Task
		for _, input := range inputs {
			if input.GetUpstream() == 0 {
				continue
			}
			if err := q.ensure(ctx, q.stages[input.Upstream-1]); err != nil {
				return err
			}
			for _, p := range q.outputs[input.Upstream-1] {
				producers = append(producers, p.owner)
			}
		}
		// A producer can disappear while the other side of a join runs.
		if slices.ContainsFunc(producers, scheduler.Task.Lost) {
			continue
		}
		if err := q.runPartitions(ctx, stage, pending, producers); err != nil {
			return err
		}
	}
}

type outcome struct {
	task    scheduler.Task
	err     error
	missing *pb.Block
}

// Finish every attempt before repairing its inputs. Two consumers can lose
// the same block, and neither may hold a worker slot while waiting for it.
func (q *queryRun) runPartitions(ctx context.Context, stage *pb.Stage, pending []uint32, producers []scheduler.Task) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	results := make([]outcome, len(pending))
	parts := q.outputs[stage.Id-1]
	var wg sync.WaitGroup
	for i, partition := range pending {
		parts[partition].attempts++
		spec := scheduler.Spec{
			QueryID: q.id, StageID: stage.Id, Partition: partition,
			Exchange: stage.Exchange, Attempt: parts[partition].attempts,
		}
		wg.Go(func() {
			task, err := q.scheduler.Acquire(ctx, spec)
			if err != nil {
				cancel(rpcError(ctx, codes.Unavailable, err))
				return
			}
			result := q.attempt(ctx, stage, task, producers)
			q.scheduler.Finish(result.task, result.err)
			results[i] = result
			if result.err != nil && result.missing == nil && !errors.Is(result.err, scheduler.ErrWorkerLost) {
				cancel(result.err)
			}
		})
	}
	wg.Wait()
	for i, r := range results {
		if r.task.ID == "" {
			continue
		}
		if stage.Exchange != pb.Exchange_RETURN {
			q.contacted[r.task.Address] = r.task.WorkerID
		}
		if r.err == nil {
			parts[pending[i]].owner = r.task
		}
		if b := r.missing; b != nil {
			q.outputs[b.StageId-1][b.Partition].owner = scheduler.Task{}
		}
	}
	return context.Cause(ctx)
}

func (q *queryRun) attempt(ctx context.Context, stage *pb.Stage, task scheduler.Task, producers []scheduler.Task) outcome {
	watched, stop := scheduler.Watch(ctx, append([]scheduler.Task{task}, producers...))
	defer stop()
	err := q.dispatch(watched, stage, &task, producers)
	r := outcome{task: task, err: err}
	if ctx.Err() != nil {
		r.err = ctx.Err()
		return r
	}
	if err == nil {
		return r
	}
	if errors.Is(context.Cause(watched), scheduler.ErrWorkerLost) {
		r.err = scheduler.ErrWorkerLost
		return r
	}

	st := status.Convert(err)
	for _, detail := range st.Details() {
		block, ok := detail.(*pb.Block)
		if !ok {
			continue
		}
		if block.QueryId != q.id || (st.Code() != codes.NotFound && st.Code() != codes.Unavailable) {
			return r
		}
		for _, p := range producers {
			if p.StageID != block.StageId || p.Partition != block.Partition || p.Attempt != block.Attempt {
				continue
			}
			if st.Code() == codes.Unavailable {
				q.scheduler.Evict(p)
			}
			r.missing = block
			break
		}
		return r
	}
	if st.Code() == codes.Unavailable || st.Code() == codes.Canceled {
		q.scheduler.Evict(task)
		r.err = errors.Join(scheduler.ErrWorkerLost, err)
	}
	return r
}
