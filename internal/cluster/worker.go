package cluster

import (
	"context"
	"errors"
	"log"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"queryfleet/internal/execution"
	"queryfleet/internal/planwire"
	pb "queryfleet/internal/rpcpb"
	"queryfleet/internal/stream"
)

type Worker struct {
	pb.UnimplementedWorkerServer
	Tables execution.Tables
}

func (w *Worker) Execute(req *pb.TaskRequest, out grpc.ServerStreamingServer[pb.ResultChunk]) error {
	if req.TaskId == "" || req.Partition != 0 {
		return status.Error(codes.InvalidArgument, "expected a task ID and partition zero")
	}
	plan, err := planwire.Decode(req.Plan)
	if err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	ctx := out.Context()
	op, err := w.Tables.Execute(ctx, plan)
	if err != nil {
		return rpcError(ctx, codes.FailedPrecondition, err)
	}
	err = stream.Write(ctx, op, func(data []byte) error { return out.Send(&pb.ResultChunk{Data: data}) })
	if err = errors.Join(err, op.Close()); err != nil {
		return rpcError(ctx, codes.Internal, err)
	}
	return nil
}

// Maintain renews membership independently of long-running tasks. If a lease
// expires or the coordinator restarts, the worker registers again.
func Maintain(ctx context.Context, c pb.CoordinatorClient, id string, port int, interval time.Duration) {
	tick := time.NewTicker(interval)
	defer tick.Stop()
	registered := false
	for ctx.Err() == nil {
		call, cancel := context.WithTimeout(ctx, interval)
		var err error
		if registered {
			_, err = c.Heartbeat(call, &pb.WorkerID{Id: id})
		} else {
			_, err = c.Register(call, &pb.Registration{Id: id, Port: uint32(port)})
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
