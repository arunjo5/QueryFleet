package cluster

import (
	"context"
	"crypto/rand"
	"errors"
	"log"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"queryfleet/internal/execution"
	"queryfleet/internal/operator"
	"queryfleet/internal/planwire"
	pb "queryfleet/internal/rpcpb"
	"queryfleet/internal/shuffle"
	"queryfleet/internal/stages"
	"queryfleet/internal/stream"
)

type Worker struct {
	pb.UnimplementedWorkerServer
	Tables  execution.Tables
	Shuffle *shuffle.Store
	readers sync.Map // query ID to *peers, released by Drop
}

func (w *Worker) Execute(req *pb.TaskRequest, out grpc.ServerStreamingServer[pb.ResultChunk]) error {
	if req.TaskId == "" || req.QueryId == "" || req.Attempt == 0 || req.Stage == nil {
		return status.Error(codes.InvalidArgument, "expected a task, query, attempt and stage")
	}
	plan, err := planwire.Decode(req.Plan)
	if err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	ctx := out.Context()
	report := &pb.TaskReport{}
	var readers *peers
	if len(req.Inputs) > 0 {
		set, _ := w.readers.LoadOrStore(req.QueryId, &peers{})
		readers = set.(*peers)
	}
	fetch := func(upstream *pb.Input) (operator.Operator, error) {
		return openInput(ctx, req, upstream, report, readers)
	}
	stage := req.Stage
	op, err := stages.Open(ctx, w.Tables, plan, stage, req.Partition, fetch)
	if err != nil {
		return rpcError(ctx, codes.FailedPrecondition, err)
	}
	if stage.Exchange == pb.Exchange_RETURN {
		err = stream.Write(ctx, op, func(data []byte) error { return out.Send(&pb.ResultChunk{Data: data}) })
	} else if w.Shuffle == nil {
		err = status.Error(codes.FailedPrecondition, "worker has no shuffle storage")
	} else {
		id := shuffle.Output{Query: req.QueryId, Stage: stage.Id, Partition: req.Partition, Attempt: req.Attempt}
		report.ShuffleBytes, err = w.Shuffle.Write(ctx, id, op, stage.HashKeys, stage.Buckets)
	}
	if err = errors.Join(err, op.Close()); err != nil {
		return rpcError(ctx, codes.Internal, err)
	}
	return out.Send(&pb.ResultChunk{Report: report})
}

// Maintain renews membership independently of long-running tasks. If a lease
// expires or the coordinator restarts, the worker registers again.
func Maintain(ctx context.Context, c pb.CoordinatorClient, id string, port int, interval time.Duration) {
	tick := time.NewTicker(interval)
	defer tick.Stop()
	instance := rand.Text()
	registered := false
	for ctx.Err() == nil {
		call, cancel := context.WithTimeout(ctx, interval)
		var err error
		if registered {
			_, err = c.Heartbeat(call, &pb.WorkerID{Id: id, Instance: instance})
		} else {
			_, err = c.Register(call, &pb.Registration{Id: id, Port: uint32(port), Instance: instance})
			if err == nil {
				log.Printf("registered worker %s", id)
			}
		}
		cancel()
		if err != nil && ctx.Err() == nil {
			log.Printf("worker %s membership: %v", id, err)
		}
		registered = err == nil
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}
