// Package cluster connects QueryFleet's planner, scheduler and worker RPCs.
package cluster

import (
	"context"
	"crypto/rand"
	"errors"
	"net"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"

	"queryfleet/internal/execution"
	"queryfleet/internal/planwire"
	pb "queryfleet/internal/rpcpb"
	"queryfleet/internal/scheduler"
	"queryfleet/internal/stages"
)

type Coordinator struct {
	pb.UnimplementedCoordinatorServer
	tables execution.Tables
	tasks  *scheduler.Scheduler
}

func NewCoordinator(tables execution.Tables, ttl time.Duration) *Coordinator {
	return &Coordinator{tables: tables, tasks: scheduler.New(ttl)}
}

func (c *Coordinator) Register(ctx context.Context, req *pb.Registration) (*pb.Ack, error) {
	if strings.TrimSpace(req.Id) == "" || len(req.Id) > 128 || req.Port == 0 || req.Port > 65535 {
		return nil, status.Error(codes.InvalidArgument, "expected worker ID and TCP port")
	}
	if strings.TrimSpace(req.Instance) == "" || len(req.Instance) > 128 {
		return nil, status.Error(codes.InvalidArgument, "expected worker instance ID")
	}
	p, ok := peer.FromContext(ctx)
	if !ok || p.Addr == nil {
		return nil, status.Error(codes.InvalidArgument, "missing peer address")
	}
	host, _, err := net.SplitHostPort(p.Addr.String())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "missing TCP peer")
	}
	addr := net.JoinHostPort(host, strconv.Itoa(int(req.Port)))
	if err := c.tasks.Register(req.Id, addr, req.Instance); err != nil {
		return nil, status.Error(codes.AlreadyExists, err.Error())
	}
	return &pb.Ack{}, nil
}

func (c *Coordinator) Heartbeat(_ context.Context, req *pb.WorkerID) (*pb.Ack, error) {
	if !c.tasks.Heartbeat(req.Id, req.Instance) {
		return nil, status.Error(codes.NotFound, "worker must register")
	}
	return &pb.Ack{}, nil
}

func (c *Coordinator) Status(context.Context, *pb.Empty) (*pb.ClusterStatus, error) {
	workers, tasks := c.tasks.Snapshot()
	out := &pb.ClusterStatus{}
	for _, w := range workers {
		out.Workers = append(out.Workers, &pb.WorkerInfo{Id: w.ID, Address: w.Address, Busy: w.Busy, LastSeenUnixMs: w.LastSeen.UnixMilli()})
	}
	for _, t := range tasks {
		out.Tasks = append(out.Tasks, &pb.TaskInfo{
			Id: t.ID, Partition: t.Partition, WorkerId: t.WorkerID,
			State: t.State, Error: t.Error,
			QueryId: t.QueryID, StageId: t.StageID, Exchange: t.Exchange, Attempt: t.Attempt,
			Report: &pb.TaskReport{RemoteRows: t.RemoteRows, ShuffleBytes: t.ShuffleBytes},
		})
	}
	return out, nil
}

func (c *Coordinator) Query(req *pb.QueryRequest, out grpc.ServerStreamingServer[pb.ResultChunk]) error {
	ctx := out.Context()
	plan, err := c.tables.Plan(ctx, req.Sql)
	if err != nil {
		return rpcError(ctx, codes.InvalidArgument, err)
	}
	wire, err := planwire.Encode(plan)
	if err != nil {
		return rpcError(ctx, codes.Internal, err)
	}
	workers, _ := c.tasks.Snapshot()
	graph := stages.Build(plan, uint32(len(workers)))
	run := queryRun{
		id: rand.Text(), scheduler: c.tasks, plan: wire,
		stages: graph,
	}
	defer run.cleanup()
	return run.execute(ctx, out.Send)
}

func rpcError(ctx context.Context, code codes.Code, err error) error {
	if ctx.Err() != nil {
		return status.FromContextError(ctx.Err()).Err()
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return status.FromContextError(err).Err()
	}
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Error(code, err.Error())
}
