package expression_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"queryfleet/internal/expression"
	"queryfleet/internal/parser"
	"queryfleet/internal/sqlast"
)

// Parsing the scalar makes the SQL truth tables below readable and exercises
// the boundary between the parser and binder.
func scalar(t *testing.T, sql string) *sqlast.Expr {
	t.Helper()
	q, err := parser.Parse("SELECT " + sql + " FROM items")
	if err != nil {
		t.Fatal(err)
	}
	return q.Targets[0].Expr
}

func fixture(t *testing.T) (context.Context, arrow.RecordBatch) {
	t.Helper()
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { mem.AssertSize(t, 0) })
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "qty", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "price", Type: &arrow.Decimal128Type{Precision: 15, Scale: 2}},
		{Name: "label", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "day", Type: arrow.FixedWidthTypes.Date32},
		{Name: "ok", Type: arrow.FixedWidthTypes.Boolean, Nullable: true},
	}, nil)
	b, _, err := array.RecordFromJSON(mem, schema, strings.NewReader(`[
		{"id":9007199254740992,"qty":2,"price":"12.25","label":"PROMO X","day":"2024-01-31","ok":true},
		{"id":9007199254740993,"qty":0,"price":"10.50","label":"X","day":"2024-02-29","ok":false},
		{"id":1,"qty":null,"price":"0.01","label":null,"day":"2023-01-31","ok":null}
	]`))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(b.Release)
	return compute.WithAllocator(t.Context(), mem), b
}

func TestEval(t *testing.T) {
	ctx, b := fixture(t)
	for sql, want := range map[string]string{
		"qty*2+1":                 "5,1,NULL",
		"-qty":                    "-2,0,NULL",
		"id=9007199254740993":     "false,true,false",
		"qty between 0 and 2":     "true,true,NULL",
		"qty not between 1 and 2": "false,true,NULL",
		"label in ('X','Y',null)": "NULL,true,NULL",
		"label not in ('X','Y')":  "true,false,NULL",
		"label like 'PROMO%'":     "true,false,NULL",
		"label like 'X'":          "false,true,NULL",
		"ok = true":               "true,false,NULL",
		"ok = false":              "false,true,NULL",
		"qty > 0 and 1/qty>0":     "true,false,NULL",
		"0.35 / 1":                "0.35,0.35,0.35",
		"qty/2+1":                 "2,1,NULL",
		"price*(1-0.06)*(1+0.05)": "12.09075,10.3635,0.00987",
		"ok and null":             "NULL,false,NULL",
		"ok or null":              "true,NULL,NULL",
		"ok and false":            "false,false,false",
		"ok or true":              "true,true,true",
		"not ok":                  "false,true,NULL",
		"ok is null":              "false,false,true",
		"ok is not null":          "true,true,false",
		"case when ok then 1/qty when qty=0 then 8 else 3 end": "0.5,8,3",
		"case when qty<>0 then label end":                      "PROMO X,NULL,NULL",
		"case when ok then price else 0 end":                   "12.25,0,0",
		"price*(1-0.06)":                                       "11.515,9.87,0.0094",
		"price between 0.05-0.01 and 12.25":                    "true,true,false",
		"day + interval '1' month":                             "2024-02-29,2024-03-29,2023-02-28",
		"day - interval '1 year'":                              "2023-01-31,2023-02-28,2022-01-31",
		"day < date '2024-01-01' + interval '31 days'":         "true,false,true",
		"date '1998-12-01' - interval '90' day":                "1998-09-02,1998-09-02,1998-09-02",
		"NULL":                                                 "NULL,NULL,NULL",
	} {
		t.Run(sql, func(t *testing.T) {
			p, err := expression.Bind(scalar(t, sql), b.Schema())
			if err != nil {
				t.Fatal(err)
			}
			out, err := p.Eval(ctx, b)
			if err != nil {
				t.Fatal(err)
			}
			defer out.Release()
			if !arrow.TypeEqual(p.Type(), out.DataType()) {
				t.Fatalf("bound %s, got %s", p.Type(), out.DataType())
			}
			got := make([]string, out.Len())
			for i := range got {
				if out.DataType().ID() == arrow.NULL || out.IsNull(i) {
					got[i] = "NULL"
				} else {
					got[i] = out.ValueStr(i)
				}
			}
			if strings.Join(got, ",") != want {
				t.Errorf("got %v, want %s", got, want)
			}
		})
	}
}

func TestFailures(t *testing.T) {
	ctx, b := fixture(t)
	for _, sql := range []string{
		"unknown_col", "price + label", "qty and ok", "qty=label", "not qty",
		"case when ok then label else qty end", "case when qty then 1 end",
		"label like '%XYZ%'", "label like 'A_B'", "date '2023-02-29'", "sum(qty)",
		"qty in ('X',1)", "label like label", "price * 1e-38", "1e-39",
		"day + interval '3 hours'", "price + interval '1 month'",
	} {
		if _, err := expression.Bind(scalar(t, sql), b.Schema()); err == nil {
			t.Errorf("bound invalid expression %s", sql)
		}
	}
	for _, sql := range []string{"1/qty", "9223372036854775807 + 1", "1.0e30 * 1.0e30"} {
		p, err := expression.Bind(scalar(t, sql), b.Schema())
		if err != nil {
			t.Fatal(err)
		}
		if a, err := p.Eval(ctx, b); err == nil {
			a.Release()
			t.Errorf("expected error for %s", sql)
		}
	}
}

func TestColumnOwnershipAndCancellation(t *testing.T) {
	ctx, b := fixture(t)
	p, err := expression.Bind(scalar(t, "price"), b.Schema())
	if err != nil {
		t.Fatal(err)
	}
	a, err := p.Eval(ctx, b)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Release()
	if a != b.Column(2) {
		t.Fatal("column reference copied the array")
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := p.Eval(canceled, b); !errors.Is(err, context.Canceled) {
		t.Errorf("cancellation: %v", err)
	}
}

func TestConstantInt(t *testing.T) {
	for sql, want := range map[string]int64{
		"date '1969-12-31'":                      -1,
		"date '1970-01-01' + interval '1 month'": 31,
		"9007199254740993":                       9007199254740993,
		"10 + 3 * 2":                             16,
	} {
		if got, ok := expression.ConstantInt(scalar(t, sql)); !ok || got != want {
			t.Errorf("%s = %d, %v", sql, got, ok)
		}
	}
	for _, sql := range []string{"NULL", "qty", "1/0", "true", "1.25", "'string'"} {
		if _, ok := expression.ConstantInt(scalar(t, sql)); ok {
			t.Errorf("unsafe pruning bound for %s", sql)
		}
	}
}
