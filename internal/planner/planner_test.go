package planner_test

import (
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"

	"queryfleet/internal/planner"
	"queryfleet/internal/storage"
)

func catalog() planner.Catalog {
	schema := func(names ...string) *arrow.Schema {
		var fields []arrow.Field
		for _, name := range names {
			fields = append(fields, arrow.Field{Name: name, Type: arrow.PrimitiveTypes.Int64})
		}
		return arrow.NewSchema(fields, nil)
	}
	return planner.Catalog{"a": schema("id", "other", "unused"), "b": schema("bid"), "c": schema("id")}
}

func mustPlan(t *testing.T, sql string) *planner.PhysicalPlan {
	t.Helper()
	p, err := planner.PlanSQL(sql, catalog())
	if err != nil {
		t.Fatal(sql, err)
	}
	return p
}

func TestJoinScopesAndOrdering(t *testing.T) {
	// The first ON sees only a and b. The output id takes precedence over
	// the two possible input columns in ORDER BY.
	p := mustPlan(t, "SELECT a.id FROM a JOIN b ON id=b.bid JOIN c ON b.bid=c.id ORDER BY id")
	if p.OrderBy[0].Expr.Table != "a" || p.Joins[0].Keys[0].Left.Table != "a" {
		t.Fatal(p.Explain())
	}
	p = mustPlan(t, `SELECT x.id AS k, y.id FROM a x,c y,b
		WHERE x.id=bid AND y.id=bid AND x.other>5 AND (x.id=7 OR y.id=1)
		ORDER BY k DESC, 2 LIMIT 0`)
	if p.Joins[0].Right.Table.Name != "b" || p.Joins[1].Right.Table.Name != "c" ||
		p.Residual == nil || p.Residual.Op != "or" || p.First.Range.Column != "other" ||
		p.OrderBy[0].Expr.Table != "x" || p.OrderBy[1].Expr.Table != "y" || *p.Limit != 0 {
		t.Fatal(p.Explain())
	}
}

func TestBindingsAndColumnPruning(t *testing.T) {
	p := mustPlan(t, "SELECT a.*, other+1 AS plus_one FROM a")
	if p.Output.NumFields() != 4 || p.Output.Field(3).Name != "plus_one" {
		t.Fatal(p.Explain())
	}
	p = mustPlan(t, "SELECT min(other), max(other), count(*), avg(id), sum(other) FROM a")
	if len(p.Aggregates) != 5 || p.Output.Field(3).Type.ID() != arrow.FLOAT64 || !slices.Equal(p.First.Columns, []string{"id", "other"}) {
		t.Fatal(p.Explain())
	}
	p = mustPlan(t, "SELECT 42 FROM a")
	if !slices.Equal(p.First.Columns, []string{"id"}) {
		t.Fatal(p.Explain())
	}
	p = mustPlan(t, "SELECT other FROM a ORDER BY id")
	if !slices.Equal(p.First.Columns, []string{"id", "other"}) {
		t.Fatal(p.Explain())
	}
}

func TestRangeInference(t *testing.T) {
	for _, tc := range []struct {
		pred   string
		lo, hi int64
	}{
		{"2 < id AND id <= 8 AND id > 4", 5, 8},
		{"id BETWEEN 7 AND 9", 7, 9},
		{"id = 9007199254740993", 9007199254740993, 9007199254740993},
		{"id < -1", math.MinInt64, -2},
		{"id >= 0 AND (other < 1 OR id > 10)", 0, math.MaxInt64},
	} {
		p := mustPlan(t, "SELECT id FROM a WHERE "+tc.pred)
		if r := p.First.Range; r == nil || r.Column != "id" || r.Min != tc.lo || r.Max != tc.hi {
			t.Errorf("%s: %+v", tc.pred, r)
		}
	}
	for _, pred := range []string{"id<1 OR id>4", "id > 9223372036854775807", "id < -9223372036854775808", "id < 3 AND id >= 3", "id < other", "id > 1.5"} {
		p := mustPlan(t, "SELECT id FROM a WHERE "+pred)
		if p.First.Range != nil || p.First.Filter == nil {
			t.Errorf("unsafe pushdown for %s: %s", pred, p.Explain())
		}
	}
}

func TestInvalidPlans(t *testing.T) {
	for sql, reason := range map[string]string{
		"SELECT * FROM missing":                "unknown",
		"SELECT lost FROM a":                   "unknown column",
		"SELECT x.* FROM a":                    "unknown table",
		"SELECT a.id FROM a x":                 "unknown column",
		"SELECT * FROM a x, b x":               "duplicate table",
		"SELECT id FROM a JOIN c ON a.id=c.id": "ambiguous",
		"SELECT a.id FROM a JOIN b ON a.id=c.id JOIN c ON b.bid=c.id": "JOIN ON",
		"SELECT a.id FROM a, b, c WHERE a.id=bid":                     "equality key",
		"SELECT a.id FROM a JOIN c ON a.id<c.id":                      "equality key",
		"SELECT id FROM a WHERE id":                                   "boolean",
		"SELECT id FROM a WHERE sum(id)>1":                            "aggregate",
		"SELECT sum(max(id)) FROM a":                                  "aggregate",
		"SELECT id, count(*) FROM a":                                  "GROUP BY",
		"SELECT id FROM a GROUP BY other":                             "GROUP BY",
		"SELECT id, other AS id FROM a ORDER BY id":                   "ambiguous",
		"SELECT id FROM a ORDER BY 2":                                 "out of range",
		"SELECT sum('hi') FROM a":                                     "numeric",
		"SELECT id FROM a WHERE id='xx'":                              "incompatible",
	} {
		if p, err := planner.PlanSQL(sql, catalog()); err == nil || p != nil || !strings.Contains(err.Error(), reason) {
			t.Errorf("%s: want %q error, got %v", sql, reason, err)
		}
	}
}

func TestChooseBuildSides(t *testing.T) {
	p := mustPlan(t, "SELECT x.id FROM a AS x JOIN b ON x.id=b.bid JOIN c ON c.id=b.bid")
	p.SetLayouts(map[string]storage.Layout{"a": {Rows: 5}, "b": {Rows: 100}, "c": {Rows: 10}})
	if !p.Joins[0].BuildLeft || p.Joins[1].BuildLeft {
		t.Fatalf("expected smaller input to supply each hash table:\n%s", p.Explain())
	}
}
