// Package stages cuts the physical plan at exchanges, in producer-first order.
package stages

import (
	"queryfleet/internal/execution"
	"queryfleet/internal/planner"
	pb "queryfleet/internal/rpcpb"
)

const broadcastRows = 16_384

func Build(p *planner.PhysicalPlan, width uint32) []*pb.Stage {
	if width <= 1 || (len(p.Joins) == 0 && p.First.Layout.Groups() <= 1) || (p.Limit != nil && *p.Limit == 0) {
		return []*pb.Stage{{Id: 1, Partitions: 1, Phase: pb.Stage_SINGLE}}
	}
	var stages []*pb.Stage
	emit := func(stage *pb.Stage, exchange pb.Exchange, keys []string) *pb.Input {
		stage.Id = uint32(len(stages) + 1)
		stage.Exchange = exchange
		switch exchange {
		case pb.Exchange_HASH:
			stage.Buckets = width
			stage.HashKeys = keys
		case pb.Exchange_BROADCAST, pb.Exchange_GATHER:
			stage.Buckets = 1
		}
		stages = append(stages, stage)
		return &pb.Input{Upstream: stage.Id, Producers: stage.Partitions}
	}
	current := &pb.Stage{Partitions: width, Source: &pb.Input{}}
	for i, j := range p.Joins {
		right := &pb.Input{Scan: uint32(i + 1)}
		switch {
		case i == 0 && j.BuildLeft && p.First.Layout.Rows <= broadcastRows:
			current.Partitions = 1
			left := emit(current, pb.Exchange_BROADCAST, nil)
			current = &pb.Stage{Partitions: width, Source: left}
		case j.Right.Layout.Rows <= broadcastRows:
			right = emit(&pb.Stage{Partitions: 1, Source: right}, pb.Exchange_BROADCAST, nil)
		default:
			var lk, rk []string
			for _, key := range j.Keys {
				lk = append(lk, execution.ColumnName(key.Left))
				rk = append(rk, execution.ColumnName(key.Right))
			}
			left := emit(current, pb.Exchange_HASH, lk)
			right = emit(&pb.Stage{Partitions: width, Source: right}, pb.Exchange_HASH, rk)
			current = &pb.Stage{Partitions: width, Source: left}
		}
		current.Joins = append(current.Joins, &pb.JoinStep{Index: uint32(i), Right: right})
	}

	current.Phase = pb.Stage_PARTIAL
	if len(p.GroupBy) > 0 {
		partial := emit(current, pb.Exchange_HASH, execution.Groups(p))
		current = &pb.Stage{Source: partial, Partitions: width, Phase: pb.Stage_FINAL}
	}
	gathered := emit(current, pb.Exchange_GATHER, nil)
	result := &pb.Stage{Source: gathered, Partitions: 1, Phase: pb.Stage_OUTPUT}
	// A global aggregate has just one group, so the output worker merges it.
	if len(p.GroupBy) == 0 && len(p.Aggregates) > 0 {
		result.Phase = pb.Stage_FINAL
	}
	emit(result, pb.Exchange_RETURN, nil)
	return stages
}
