package stages

import (
	"context"
	"errors"
	"fmt"

	"queryfleet/internal/execution"
	"queryfleet/internal/operator"
	"queryfleet/internal/planner"
	pb "queryfleet/internal/rpcpb"
	"queryfleet/internal/storage"
)

// Open binds a single partition. The caller supplies how to open its incoming
// shuffle streams so operator execution is independent of the transport.
func Open(ctx context.Context, tables execution.Tables, p *planner.PhysicalPlan, stage *pb.Stage, partition uint32, fetch func(*pb.Input) (operator.Operator, error)) (operator.Operator, error) {
	if stage.GetId() == 0 || partition >= stage.Partitions || !validExchange(stage) {
		return nil, errors.New("invalid stage or partition")
	}
	if stage.Phase == pb.Stage_SINGLE {
		return tables.Execute(ctx, p)
	}
	open := func(in *pb.Input) (operator.Operator, error) {
		if in == nil {
			return nil, errors.New("missing stage input")
		}
		if in.Upstream != 0 {
			if in.Upstream >= stage.Id || in.Scan != 0 || in.Producers == 0 {
				return nil, errors.New("invalid upstream reference")
			}
			return fetch(in)
		}
		scan := p.First
		if in.Scan > 0 {
			if int(in.Scan) > len(p.Joins) {
				return nil, errors.New("invalid scan index")
			}
			scan = p.Joins[in.Scan-1].Right
		}
		return tables.Scan(ctx, scan, &storage.Partition{Layout: scan.Layout, Index: int(partition), Count: int(stage.Partitions)})
	}
	op, err := open(stage.Source)
	if err != nil {
		return nil, err
	}
	for _, step := range stage.Joins {
		if step == nil || int(step.Index) >= len(p.Joins) {
			return nil, errors.Join(errors.New("invalid join index"), op.Close())
		}
		right, err := open(step.Right)
		if err != nil {
			return nil, errors.Join(err, op.Close())
		}
		op, err = execution.Join(op, right, p.Joins[step.Index])
		if err != nil {
			return nil, err
		}
	}
	switch stage.Phase {
	case pb.Stage_ROWS:
	case pb.Stage_PARTIAL:
		op, err = execution.Reduce(op, p, execution.Partial)
	case pb.Stage_FINAL:
		op, err = execution.Reduce(op, p, execution.Final)
	case pb.Stage_OUTPUT:
	default:
		return nil, errors.Join(fmt.Errorf("unknown stage phase %d", stage.Phase), op.Close())
	}
	if err != nil {
		return nil, err
	}
	if stage.Exchange == pb.Exchange_RETURN {
		return execution.Output(op, p)
	}
	return op, nil
}

func validExchange(s *pb.Stage) bool {
	switch s.Exchange {
	case pb.Exchange_HASH:
		return len(s.HashKeys) > 0 && s.Buckets == s.Partitions && (s.Phase == pb.Stage_ROWS || s.Phase == pb.Stage_PARTIAL)
	case pb.Exchange_BROADCAST:
		return s.Partitions == 1 && s.Buckets == 1 && s.Phase == pb.Stage_ROWS
	case pb.Exchange_GATHER:
		return s.Buckets == 1 && (s.Phase == pb.Stage_PARTIAL || s.Phase == pb.Stage_FINAL)
	case pb.Exchange_RETURN:
		return s.Partitions == 1 && s.Buckets == 0 && (s.Phase == pb.Stage_SINGLE || s.Phase == pb.Stage_OUTPUT || s.Phase == pb.Stage_FINAL)
	}
	return false
}
