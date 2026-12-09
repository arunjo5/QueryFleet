package parser

import (
	"slices"
	"strings"
	"testing"

	"queryfleet/internal/sqlast"
)

func mustParse(t *testing.T, sql string) *sqlast.Select {
	t.Helper()
	q, err := Parse(sql)
	if err != nil {
		t.Fatalf("Parse(%q): %v", sql, err)
	}
	return q
}

func TestParseSelect(t *testing.T) {
	q := mustParse(t, `SELECT o.id, SUM(l.price * (1 - l.discount)) AS revenue, count(*)
		FROM orders o INNER JOIN lineitem AS l ON o.id = l.order_id
		WHERE l.shipdate >= DATE '1995-03-15'
		GROUP BY o.id ORDER BY revenue DESC, o.id ASC LIMIT 10;`)
	want := []sqlast.Table{{Name: "orders", Alias: "o"}, {Name: "lineitem", Alias: "l"}}
	if !slices.Equal(q.From, want) || len(q.Targets) != 3 || q.Targets[1].Alias != "revenue" {
		t.Fatalf("unexpected tables or targets: %+v", q)
	}
	if got := shape(q.Targets[1].Expr); got != "aggregate:sum(*(l.price,-(int:1,l.discount)))" {
		t.Errorf("SUM = %s", got)
	}
	if got := shape(q.Targets[2].Expr); got != "aggregate:count" {
		t.Errorf("COUNT(*) = %s", got)
	}
	if len(q.Joins) != 1 || !slices.Equal(q.Joins[0].Tables, want) || shape(q.Joins[0].On) != "=(o.id,l.order_id)" {
		t.Fatalf("unexpected JOIN scope or condition: %+v", q.Joins)
	}
	if got := shape(q.Where); got != ">=(l.shipdate,date:1995-03-15)" {
		t.Errorf("predicate = %s", got)
	}
	if len(q.GroupBy) != 1 || shape(q.GroupBy[0]) != "o.id" || len(q.OrderBy) != 2 ||
		shape(q.OrderBy[0].Expr) != "revenue" || !q.OrderBy[0].Desc || q.OrderBy[1].Desc ||
		q.Limit == nil || *q.Limit != 10 {
		t.Fatalf("unexpected grouping, ordering or limit: %+v", q)
	}
}

func TestStarsAndNames(t *testing.T) {
	q := mustParse(t, `SELECT *, a.*, "B"."Id" AS "Key" FROM A, b "B" LIMIT 0`)
	if q.From[0].Name != "a" || q.From[1].Alias != "B" || q.Targets[0].Expr.Op != "star" ||
		q.Targets[1].Expr.Op != "star" || q.Targets[1].Expr.Table != "a" ||
		shape(q.Targets[2].Expr) != "B.Id" || q.Targets[2].Alias != "Key" ||
		q.Limit == nil || *q.Limit != 0 {
		t.Fatalf("unexpected SELECT: %+v", q)
	}
}

// Compact structural assertions check precedence without relying on pointer
// identity or the PostgreSQL parser's source locations.
func shape(e *sqlast.Expr) string {
	if e.Op == "column" {
		if e.Table != "" {
			return e.Table + "." + e.Text
		}
		return e.Text
	}
	out := e.Op
	if e.Text != "" {
		out += ":" + e.Text
	}
	if len(e.Args) == 0 {
		return out
	}
	var args []string
	for _, a := range e.Args {
		args = append(args, shape(a))
	}
	return out + "(" + strings.Join(args, ",") + ")"
}

func TestExpressions(t *testing.T) {
	for sql, want := range map[string]string{
		"x OR y AND z AND NOT k":                                      "or(x,and(and(y,z),not(k)))",
		"x IS NULL OR y IS NOT NULL":                                  "or(is null(x),is not null(y))",
		"CASE WHEN x IN ('a','b') THEN 1 WHEN y LIKE 'X%' THEN 2 END": "case(in(x,string:a,string:b),int:1,like(y,string:X%),int:2,null)",
		"CASE WHEN true THEN -x ELSE 0 END":                           "case(bool:true,-(x),int:0)",
		"x NOT BETWEEN 0.05 AND 0.07":                                 "not(between(x,decimal:0.05,decimal:0.07))",
		"x NOT IN (1,NULL)":                                           "not(in(x,int:1,null))",
		"x NOT LIKE 'PROMO%'":                                         "not(like(x,string:PROMO%))",
		"9007199254740993":                                            "int:9007199254740993",
		"avg(x) / max(y) + min(z)":                                    "+(/(aggregate:avg(x),aggregate:max(y)),aggregate:min(z))",
		"DATE '1995-01-01' + INTERVAL '3' MONTH":                      "+(date:1995-01-01,interval:3 month)",
		"INTERVAL '90' DAY":                                           "interval:90 day",
		"INTERVAL '1' YEAR":                                           "interval:1 year",
		"INTERVAL '3 months'":                                         "interval:3 months",
	} {
		q := mustParse(t, "SELECT "+sql+" FROM t")
		if got := shape(q.Targets[0].Expr); got != want {
			t.Errorf("%s: got %s, want %s", sql, got, want)
		}
	}
}

func TestRejectUnsupportedSQL(t *testing.T) {
	for _, sql := range []string{
		"", "SELECT FROM", "DELETE FROM t", "SELECT 1", "SELECT * FROM t; SELECT * FROM u", "SELECT * FROM t\x00; DROP TABLE t",
		"SELECT * FROM (SELECT a FROM t) q", "SELECT a FROM t WHERE a IN (SELECT b FROM u)",
		"SELECT * FROM t LEFT JOIN u ON t.x=u.x", "SELECT * FROM t JOIN u USING(id)",
		"SELECT * FROM t CROSS JOIN u", "SELECT * FROM t NATURAL JOIN u",
		"SELECT * FROM s.t", "SELECT s.t.a FROM t", "SELECT * FROM t a(x,y)",
		"SELECT DISTINCT a FROM t", "SELECT a INTO u FROM t", "SELECT * FROM t FOR UPDATE",
		"SELECT * FROM t UNION SELECT * FROM u", "WITH p AS (SELECT x FROM t) SELECT x FROM p",
		"SELECT x FROM t GROUP BY x HAVING count(*) > 1", "SELECT row_number() OVER () FROM t",
		"SELECT sum(DISTINCT x) FROM t", "SELECT sum(*) FROM t", "SELECT count() FROM t",
		"SELECT sum(x) FILTER (WHERE a) FROM t", "SELECT lower(x) FROM t", "SELECT x::int FROM t",
		"SELECT x % 2 FROM t", "SELECT x ILIKE 'a%' FROM t", "SELECT CASE x WHEN 1 THEN 2 END FROM t",
		"SELECT * FROM t LIMIT -1", "SELECT * FROM t LIMIT 1.1", "SELECT * FROM t OFFSET 1",
		"SELECT * FROM t ORDER BY x NULLS FIRST", "SELECT INTERVAL '1' HOUR FROM t",
	} {
		if q, err := Parse(sql); err == nil || q != nil {
			t.Errorf("expected error for %q, got %+v, %v", sql, q, err)
		}
	}
}
