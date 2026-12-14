package stages_test

import (
	"slices"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"

	"queryfleet/internal/planner"
	pb "queryfleet/internal/rpcpb"
	"queryfleet/internal/stages"
	"queryfleet/internal/storage"
)

func makePlan(t *testing.T, sql string, left, right int64) *planner.PhysicalPlan {
	t.Helper()
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "k", Type: arrow.PrimitiveTypes.Int64},
	}, nil)
	p, err := planner.PlanSQL(sql, planner.Catalog{"a": schema, "b": schema})
	if err != nil {
		t.Fatal(err)
	}
	p.SetLayouts(map[string]storage.Layout{"a": {Rows: left, FileGroups: []uint32{2, 2}}, "b": {Rows: right, FileGroups: []uint32{2, 2}}})
	return p
}

func TestRepartitionJoin(t *testing.T) {
	p := makePlan(t, "SELECT a.id, count(*) FROM a JOIN b ON a.id=b.k AND a.k=b.id GROUP BY a.id ORDER BY a.id LIMIT 2", 100000, 80000)
	plan := stages.Build(p, 4)
	if len(plan) != 5 {
		t.Fatal(plan)
	}
	for i, s := range plan {
		if s.Id != uint32(i+1) || (i < 4 && s.Partitions != 4) {
			t.Fatal(s)
		}
	}
	for i, keys := range [][]string{{`"a"."id"`, `"a"."k"`}, {`"b"."k"`, `"b"."id"`}, {`"a"."id"`}} {
		s := plan[i]
		if s.Exchange != pb.Exchange_HASH || s.Buckets != 4 || !slices.Equal(s.HashKeys, keys) {
			t.Fatal(s)
		}
	}
	join := plan[2]
	if join.Source.Upstream != 1 || len(join.Joins) != 1 || join.Joins[0].Right.Upstream != 2 || join.Phase != pb.Stage_PARTIAL {
		t.Fatal(join)
	}
	if plan[3].Phase != pb.Stage_FINAL || plan[3].Exchange != pb.Exchange_GATHER || plan[3].Source.Upstream != 3 {
		t.Fatal(plan[3])
	}
	if plan[4].Phase != pb.Stage_OUTPUT || plan[4].Partitions != 1 || plan[4].Exchange != pb.Exchange_RETURN {
		t.Fatal(plan[4])
	}
}

func TestBroadcastAndGlobalAggregate(t *testing.T) {
	for _, side := range []uint32{0, 1} {
		sizes := []int64{200000, 200000}
		sizes[side] = 5
		p := makePlan(t, "SELECT avg(a.id) FROM a JOIN b ON a.id=b.id", sizes[0], sizes[1])
		plan := stages.Build(p, 4)
		if len(plan) != 3 || plan[0].Source.Scan != side || plan[0].Partitions != 1 || plan[0].Exchange != pb.Exchange_BROADCAST {
			t.Fatal(plan)
		}
		join := plan[1]
		inputs := []*pb.Input{join.Source, join.Joins[0].Right}
		if inputs[side].Upstream != 1 || inputs[1-side].Scan != 1-side || join.Partitions != 4 || join.Phase != pb.Stage_PARTIAL || join.Exchange != pb.Exchange_GATHER {
			t.Fatal(join)
		}
		if plan[2].Phase != pb.Stage_FINAL || plan[2].Partitions != 1 || plan[2].Exchange != pb.Exchange_RETURN {
			t.Fatal(plan[2])
		}
	}
}

func TestScanAndSingleTaskPaths(t *testing.T) {
	p := makePlan(t, "SELECT id FROM a ORDER BY k LIMIT 3", 10000, 0)
	plan := stages.Build(p, 4)
	if len(plan) != 2 || plan[0].Exchange != pb.Exchange_GATHER || plan[1].Phase != pb.Stage_OUTPUT {
		t.Fatal(plan)
	}
	for _, plan := range [][]*pb.Stage{stages.Build(p, 1), stages.Build(makePlan(t, "SELECT id FROM a LIMIT 0", 10000, 0), 4)} {
		if len(plan) != 1 || plan[0].Phase != pb.Stage_SINGLE {
			t.Fatal(plan)
		}
	}
}

func TestRejectInvalidStage(t *testing.T) {
	p := makePlan(t, "SELECT id FROM a", 100000, 0)
	for _, test := range []struct {
		stage     *pb.Stage
		partition uint32
	}{
		{nil, 0},
		{&pb.Stage{Id: 1, Partitions: 1, Phase: pb.Stage_SINGLE}, 1},
		{&pb.Stage{Id: 1, Partitions: 2, Phase: pb.Stage_OUTPUT}, 0},
		{&pb.Stage{Id: 1, Partitions: 4, Phase: pb.Stage_ROWS, Exchange: pb.Exchange_HASH, Buckets: 4}, 0},
		{&pb.Stage{Id: 1, Partitions: 1, Phase: pb.Stage_OUTPUT, Source: &pb.Input{Upstream: 1, Producers: 1}}, 0},
		{&pb.Stage{Id: 2, Partitions: 1, Phase: pb.Stage_OUTPUT, Source: &pb.Input{Upstream: 1}}, 0},
	} {
		if op, err := stages.Open(t.Context(), nil, p, test.stage, test.partition, nil); err == nil || op != nil {
			t.Fatalf("accepted %v", test.stage)
		}
	}
}
