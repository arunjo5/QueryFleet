package planwire_test

import (
	"slices"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"google.golang.org/protobuf/proto"

	"queryfleet/internal/planner"
	"queryfleet/internal/planwire"
	pb "queryfleet/internal/rpcpb"
	"queryfleet/internal/sqlast"
	"queryfleet/internal/storage"
)

func sample(t *testing.T) *planner.PhysicalPlan {
	t.Helper()
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "price", Type: &arrow.Decimal128Type{Precision: 15, Scale: 2}},
		{Name: "day", Type: arrow.FixedWidthTypes.Date32},
	}, nil)
	p, err := planner.PlanSQL(`SELECT a.day, 100.00*sum(a.price)/sum(b.price) AS pct, count(*) AS n
		FROM items a JOIN items b ON a.id=b.id
		WHERE a.day >= DATE '1994-01-01' AND a.price > b.price
		GROUP BY a.day ORDER BY pct DESC, a.day LIMIT 0`, planner.Catalog{"items": schema})
	if err != nil {
		t.Fatal(err)
	}
	p.First.Layout = storage.Layout{Rows: 50, FileGroups: []uint32{2, 3}}
	p.Joins[0].BuildLeft = true
	return p
}

func TestRoundTrip(t *testing.T) {
	p := sample(t)
	w, err := planwire.Encode(p)
	if err != nil {
		t.Fatal(err)
	}
	buf, err := proto.Marshal(w)
	if err != nil {
		t.Fatal(err)
	}
	wire := new(pb.PhysicalPlan)
	if err := proto.Unmarshal(buf, wire); err != nil {
		t.Fatal(err)
	}
	got, err := planwire.Decode(wire)
	if err != nil {
		t.Fatal(err)
	}
	if !p.Output.Equal(got.Output) || p.Explain() != got.Explain() {
		t.Fatalf("decoded plan differs:\n%s\nwant:\n%s", got.Explain(), p.Explain())
	}
	if got.First.Layout.Rows != p.First.Layout.Rows || !slices.Equal(got.First.Layout.FileGroups, p.First.Layout.FileGroups) {
		t.Fatal("lost scan layout")
	}
	ratio := got.Targets[1].Expr
	if got.OrderBy[0].Expr != ratio || ratio.Args[0].Args[1] != got.Aggregates[0] ||
		ratio.Args[1] != got.Aggregates[1] || got.Targets[2].Expr != got.Aggregates[2] {
		t.Error("shared SELECT, ORDER BY or aggregate expression lost its identity")
	}
	if got.Limit == nil || *got.Limit != 0 || !got.Joins[0].BuildLeft {
		t.Fatal("lost limit or build side")
	}
}

func TestMalformedPlan(t *testing.T) {
	valid, err := planwire.Encode(sample(t))
	if err != nil {
		t.Fatal(err)
	}
	for name, edit := range map[string]func(*pb.PhysicalPlan){
		"missing first":      func(p *pb.PhysicalPlan) { p.First = nil },
		"missing table":      func(p *pb.PhysicalPlan) { p.First.Table = "" },
		"duplicate alias":    func(p *pb.PhysicalPlan) { p.Joins[0].Right.Alias = "a" },
		"bad range":          func(p *pb.PhysicalPlan) { p.First.Prune.Min = 1; p.First.Prune.Max = 0 },
		"missing columns":    func(p *pb.PhysicalPlan) { p.First.Columns = nil },
		"nil join":           func(p *pb.PhysicalPlan) { p.Joins[0] = nil },
		"bad join":           func(p *pb.PhysicalPlan) { p.Joins[0].Keys[0].Left = 0 },
		"nil order":          func(p *pb.PhysicalPlan) { p.OrderBy[0] = nil },
		"nil target":         func(p *pb.PhysicalPlan) { p.Targets[0] = nil },
		"wrong schema width": func(p *pb.PhysicalPlan) { p.Targets = p.Targets[:1] },
		"schema":             func(p *pb.PhysicalPlan) { p.OutputSchema = []byte("bad") },
		"bad group":          func(p *pb.PhysicalPlan) { p.GroupBy[0] = p.Aggregates[0] },
		"negative limit":     func(p *pb.PhysicalPlan) { p.Limit = proto.Int64(-1) },
		"nil expression":     func(p *pb.PhysicalPlan) { p.Expressions[0] = nil },
		"invalid filter id":  func(p *pb.PhysicalPlan) { p.First.Filter = ^uint32(0) },
		"missing aggregate":  func(p *pb.PhysicalPlan) { p.Aggregates = nil },
		"bad arity":          func(p *pb.PhysicalPlan) { p.Expressions[p.Aggregates[0]-1].Args = nil },
		"cycle":              func(p *pb.PhysicalPlan) { id := p.Aggregates[0]; p.Expressions[id-1].Args[0] = id },
	} {
		t.Run(name, func(t *testing.T) {
			w := proto.Clone(valid).(*pb.PhysicalPlan)
			edit(w)
			if _, err := planwire.Decode(w); err == nil {
				t.Fatal("malformed plan accepted")
			}
		})
	}
	if _, err := planwire.Decode(nil); err == nil {
		t.Fatal("nil plan accepted")
	}
}

func TestEncodeRejectsCycle(t *testing.T) {
	p := sample(t)
	x := &sqlast.Expr{Op: "not"}
	x.Args = []*sqlast.Expr{x}
	p.First.Filter = x
	if _, err := planwire.Encode(p); err == nil {
		t.Fatal("cycle accepted")
	}
}
