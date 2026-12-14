package cluster

import (
	"context"
	"io"
	"log"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "queryfleet/internal/rpcpb"
	"queryfleet/internal/scheduler"
)

type queryRun struct {
	id        string
	scheduler *scheduler.Scheduler
	plan      *pb.PhysicalPlan
	stages    []*pb.Stage
	tasks     [][]scheduler.Task
}

// A barrier keeps downstream readers away from partial shuffle output.
// Save locations by partition, independent of completion order.
func (q *queryRun) execute(ctx context.Context, send func(*pb.ResultChunk) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	for i, stage := range q.stages {
		q.tasks[i] = make([]scheduler.Task, stage.Partitions)
		var wg sync.WaitGroup
		for partition := range stage.Partitions {
			wg.Go(func() {
				spec := scheduler.Spec{QueryID: q.id, StageID: stage.Id, Partition: partition, Exchange: stage.Exchange}
				task, err := q.scheduler.Acquire(ctx, spec)
				if err != nil {
					cancel(rpcError(ctx, codes.Unavailable, err))
					return
				}
				q.tasks[i][partition] = task
				err = q.dispatch(ctx, stage, &task, send)
				if ctx.Err() != nil {
					err = ctx.Err()
				}
				q.scheduler.Finish(task, err)
				if err != nil {
					cancel(err)
				}
			})
		}
		wg.Wait()
		if err := context.Cause(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (q *queryRun) inputs(stage *pb.Stage, task *scheduler.Task) []*pb.Location {
	var inputs []*pb.Location
	add := func(in *pb.Input) {
		if in.GetUpstream() == 0 {
			return
		}
		source := q.stages[in.Upstream-1]
		var bucket uint32
		if source.Exchange == pb.Exchange_HASH {
			bucket = task.Partition
		}
		for _, producer := range q.tasks[in.Upstream-1] {
			inputs = append(inputs, &pb.Location{
				Address: producer.Address, Remote: producer.WorkerID != task.WorkerID,
				Block: &pb.Block{QueryId: q.id, StageId: source.Id, Partition: producer.Partition, Bucket: bucket},
			})
		}
	}
	add(stage.Source)
	for _, join := range stage.Joins {
		add(join.Right)
	}
	return inputs
}

func (q *queryRun) dispatch(ctx context.Context, stage *pb.Stage, task *scheduler.Task, send func(*pb.ResultChunk) error) error {
	conn, err := Dial(task.Address)
	if err != nil {
		return rpcError(ctx, codes.Unavailable, err)
	}
	defer conn.Close()
	in, err := pb.NewWorkerClient(conn).Execute(ctx, &pb.TaskRequest{
		TaskId: task.ID, Partition: task.Partition, Plan: q.plan,
		QueryId: q.id, Stage: stage, Inputs: q.inputs(stage, task),
	})
	if err != nil {
		return err
	}
	reported := false
	for {
		chunk, err := in.Recv()
		if err == io.EOF {
			if !reported {
				return status.Error(codes.DataLoss, "missing task report")
			}
			return nil
		}
		if err != nil {
			return err
		}
		if reported {
			return status.Error(codes.DataLoss, "unexpected chunk after task report")
		}
		if r := chunk.Report; r != nil {
			task.ShuffleBytes, task.RemoteRows = r.ShuffleBytes, r.RemoteRows
			reported = true
			continue
		}
		if stage.Exchange != pb.Exchange_RETURN {
			return status.Error(codes.DataLoss, "unexpected result from shuffle producer")
		}
		if err := send(chunk); err != nil {
			return err
		}
	}
}

func (q *queryRun) cleanup() {
	// A canceled client must not strand its completed stages on live workers.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	seen := map[string]bool{}
	var wg sync.WaitGroup
	for _, stage := range q.tasks {
		for _, task := range stage {
			if task.Exchange == pb.Exchange_RETURN || task.Address == "" || seen[task.Address] {
				continue
			}
			seen[task.Address] = true
			wg.Go(func() {
				conn, err := Dial(task.Address)
				if err == nil {
					defer conn.Close()
					_, err = pb.NewWorkerClient(conn).Drop(ctx, &pb.QueryID{Id: q.id})
				}
				if err != nil {
					log.Printf("cleanup query %s on %s: %v", q.id, task.WorkerID, err)
				}
			})
		}
	}
	wg.Wait()
}
