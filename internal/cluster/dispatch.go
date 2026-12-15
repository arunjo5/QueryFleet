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

func (q *queryRun) inputs(producers []scheduler.Task, task *scheduler.Task) []*pb.Location {
	inputs := make([]*pb.Location, 0, len(producers))
	for _, p := range producers {
		var bucket uint32
		if p.Exchange == pb.Exchange_HASH {
			bucket = task.Partition
		}
		inputs = append(inputs, &pb.Location{
			Address: p.Address, Remote: p.WorkerID != task.WorkerID,
			Block: &pb.Block{QueryId: q.id, StageId: p.StageID, Partition: p.Partition, Bucket: bucket, Attempt: p.Attempt},
		})
	}
	return inputs
}

func (q *queryRun) dispatch(ctx context.Context, stage *pb.Stage, task *scheduler.Task, producers []scheduler.Task) error {
	conn, err := Dial(task.Address)
	if err != nil {
		return rpcError(ctx, codes.Unavailable, err)
	}
	defer conn.Close()
	in, err := pb.NewWorkerClient(conn).Execute(ctx, &pb.TaskRequest{
		TaskId: task.ID, Partition: task.Partition, Attempt: task.Attempt, Plan: q.plan,
		QueryId: q.id, Stage: stage, Inputs: q.inputs(producers, task),
	})
	if err != nil {
		return err
	}
	var result *resultAttempt
	if stage.Exchange == pb.Exchange_RETURN {
		result = q.result.begin()
	}
	reported := false
	for {
		chunk, err := in.Recv()
		if err == io.EOF {
			if result != nil && result.skip != 0 {
				return status.Error(codes.DataLoss, "result retry ended before previously sent bytes")
			}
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
		if result == nil {
			return status.Error(codes.DataLoss, "unexpected result from shuffle producer")
		}
		if err := result.write(chunk.Data); err != nil {
			return err
		}
	}
}

func (q *queryRun) cleanup() {
	// A canceled client must not strand its completed stages on live workers.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for address, worker := range q.contacted {
		wg.Go(func() {
			conn, err := Dial(address)
			if err == nil {
				defer conn.Close()
				_, err = pb.NewWorkerClient(conn).Drop(ctx, &pb.QueryID{Id: q.id})
			}
			if err != nil {
				log.Printf("cleanup query %s on %s: %v", q.id, worker, err)
			}
		})
	}
	wg.Wait()
}
