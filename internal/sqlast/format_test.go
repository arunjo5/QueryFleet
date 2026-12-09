package sqlast_test

import (
	"testing"

	"queryfleet/internal/parser"
)

func TestExplainExpressions(t *testing.T) {
	q, err := parser.Parse(`SELECT s.*, count(*), 'it''s', NOT x, -amount,
		CASE WHEN x IS NULL THEN 'missing' END FROM sales s`)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"s.*", "count(*)", "'it''s'", "NOT x", "- amount", "CASE WHEN x IS NULL THEN 'missing' ELSE NULL END"}
	for i, target := range q.Targets {
		if got := target.Expr.String(); got != want[i] {
			t.Errorf("got %q, want %q", got, want[i])
		}
	}
}
