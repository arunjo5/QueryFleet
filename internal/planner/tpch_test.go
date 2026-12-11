package planner_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"

	"queryfleet/internal/planner"
)

// Only the fields used by the seven queries are needed to bind their plans.
func tpchCatalog() planner.Catalog {
	key := arrow.PrimitiveTypes.Int64
	text := arrow.BinaryTypes.String
	date := arrow.FixedWidthTypes.Date32
	money := &arrow.Decimal128Type{Precision: 15, Scale: 2}
	fields := func(dtype arrow.DataType, names string) []arrow.Field {
		var result []arrow.Field
		for _, name := range strings.Fields(names) {
			result = append(result, arrow.Field{Name: name, Type: dtype})
		}
		return result
	}
	table := func(groups ...[]arrow.Field) *arrow.Schema {
		var cols []arrow.Field
		for _, group := range groups {
			cols = append(cols, group...)
		}
		return arrow.NewSchema(cols, nil)
	}
	return planner.Catalog{
		"lineitem": table(
			fields(key, "l_orderkey l_partkey l_suppkey"),
			fields(money, "l_extendedprice l_discount l_quantity l_tax"),
			fields(text, "l_returnflag l_linestatus l_shipmode"),
			fields(date, "l_shipdate l_commitdate l_receiptdate")),
		"orders": table(
			fields(key, "o_orderkey o_custkey"), fields(date, "o_orderdate"),
			fields(arrow.PrimitiveTypes.Int32, "o_shippriority"), fields(text, "o_orderpriority")),
		"customer": table(
			fields(key, "c_custkey c_nationkey"), fields(money, "c_acctbal"),
			fields(text, "c_mktsegment c_name c_address c_phone c_comment")),
		"nation":   table(fields(key, "n_nationkey n_regionkey"), fields(text, "n_name")),
		"region":   table(fields(key, "r_regionkey"), fields(text, "r_name")),
		"supplier": table(fields(key, "s_suppkey s_nationkey")),
		"part":     table(fields(key, "p_partkey"), fields(text, "p_type")),
	}
}

// These tests use schemas only. tests/integration checks actual rows against DuckDB.
func TestTPCHPlans(t *testing.T) {
	catalog := tpchCatalog()
	for _, tc := range []struct {
		query                string
		joins, sorts, limits int
		outputs              string
	}{
		{"q1", 0, 1, 0, "l_returnflag l_linestatus sum_qty sum_base_price sum_disc_price sum_charge avg_qty avg_price avg_disc count_order"},
		{"q3", 2, 1, 1, "l_orderkey revenue o_orderdate o_shippriority"},
		{"q5", 5, 1, 0, "n_name revenue"},
		{"q6", 0, 0, 0, "revenue"},
		{"q10", 3, 1, 1, "c_custkey c_name revenue c_acctbal n_name c_address c_phone c_comment"},
		{"q12", 1, 1, 0, "l_shipmode high_line_count low_line_count"},
		{"q14", 1, 0, 0, "promo_revenue"},
	} {
		t.Run(tc.query, func(t *testing.T) {
			sql, err := os.ReadFile(filepath.Join("..", "..", "queries", "tpch", tc.query+".sql"))
			if err != nil {
				t.Fatal(err)
			}
			plan, err := planner.PlanSQL(string(sql), catalog)
			if err != nil {
				t.Fatal(err)
			}
			explain := plan.Explain()
			t.Logf("\n%s", explain)
			for op, want := range map[string]int{
				"ParquetScan": tc.joins + 1, "HashJoin": tc.joins, "HashAggregate": 1,
				"Project": 1, "Sort": tc.sorts, "Limit": tc.limits,
			} {
				if got := strings.Count(explain, op); got != want {
					t.Errorf("%s nodes = %d, want %d", op, got, want)
				}
			}
			var names []string
			for _, field := range plan.Output.Fields() {
				names = append(names, field.Name)
			}
			if got := strings.Join(names, " "); got != tc.outputs {
				t.Errorf("output = %q, want %q", got, tc.outputs)
			}
			switch tc.query {
			case "q1":
				// The 90-day subtraction must be folded before pruning.
				if r := plan.First.Range; r == nil || r.Column != "l_shipdate" || r.Max != dateDays(1998, 9, 2) {
					t.Errorf("unexpected ship date upper bound: %+v", r)
				}
			case "q5":
				// A supplier must match both the line's supplier and the customer's nation.
				if len(plan.Joins) < 3 || len(plan.Joins[2].Keys) != 2 {
					t.Error("expected both supplier join keys")
				}
			case "q6":
				// The scan uses inclusive bounds even though the SQL upper bound is exclusive.
				if r := plan.First.Range; r == nil || r.Column != "l_shipdate" || r.Min != dateDays(1994, 1, 1) || r.Max != dateDays(1994, 12, 31) {
					t.Errorf("unexpected ship date range: %+v", r)
				}
			}
		})
	}
}

func dateDays(year int, month time.Month, day int) int64 {
	return int64(arrow.Date32FromTime(time.Date(year, month, day, 0, 0, 0, 0, time.UTC)))
}
