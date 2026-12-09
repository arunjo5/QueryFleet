package planner

import (
	"math"

	"github.com/apache/arrow-go/v18/arrow"

	"queryfleet/internal/expression"
	"queryfleet/internal/sqlast"
	"queryfleet/internal/storage"
)

// Stage 1 can prune on one column. Intersect bounds on the first eligible
// column and retain the complete SQL filter for exact evaluation.
func scanRange(filter *sqlast.Expr, schema *arrow.Schema) *storage.Range {
	var result *storage.Range
	for _, term := range conjuncts(filter) {
		r, ok := bound(term)
		if !ok {
			continue
		}
		switch schema.Field(schema.FieldIndices(r.Column)[0]).Type.ID() {
		case arrow.INT32, arrow.INT64, arrow.DATE32:
		default:
			continue
		}
		if result == nil {
			result = &r
			continue
		}
		if result.Column == r.Column {
			result.Min = max(result.Min, r.Min)
			result.Max = min(result.Max, r.Max)
		}
	}
	// A contradictory WHERE clause is legal SQL. Avoid passing an invalid
	// range to storage and let the predicate produce the empty stream.
	if result != nil && result.Min > result.Max {
		return nil
	}
	return result
}

func bound(e *sqlast.Expr) (storage.Range, bool) {
	r := storage.Range{Min: math.MinInt64, Max: math.MaxInt64}
	switch e.Op {
	case "between":
		if e.Args[0].Op != "column" {
			return r, false
		}
		r.Column = e.Args[0].Text
		lo, ok := expression.ConstantInt(e.Args[1])
		hi, ok2 := expression.ConstantInt(e.Args[2])
		r.Min, r.Max = lo, hi
		return r, ok && ok2
	case "=", "<", "<=", ">", ">=":
	default:
		return r, false
	}
	left, right, op := e.Args[0], e.Args[1], e.Op
	if right.Op == "column" {
		left, right = right, left
		op = map[string]string{"=": "=", "<": ">", "<=": ">=", ">": "<", ">=": "<="}[op]
	}
	if left.Op != "column" {
		return r, false
	}
	r.Column = left.Text
	v, ok := expression.ConstantInt(right)
	if !ok {
		return r, false
	}
	switch op {
	case "=":
		r.Min, r.Max = v, v
	case "<":
		if v == math.MinInt64 {
			return r, false
		}
		r.Max = v - 1
	case "<=":
		r.Max = v
	case ">":
		if v == math.MaxInt64 {
			return r, false
		}
		r.Min = v + 1
	case ">=":
		r.Min = v
	}
	return r, true
}
