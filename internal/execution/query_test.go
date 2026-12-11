package execution_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"queryfleet/internal/execution"
)

func shipments(t *testing.T) (context.Context, execution.Tables) {
	t.Helper()
	dir := t.TempDir()
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { mem.AssertSize(t, 0) })
	money := &arrow.Decimal128Type{Precision: 15, Scale: 2}
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		{Name: "comment", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "shipdate", Type: arrow.FixedWidthTypes.Date32},
		{Name: "price", Type: money},
		{Name: "discount", Type: money, Nullable: true},
		{Name: "mode", Type: arrow.BinaryTypes.String},
	}, nil)
	for file, json := range map[string]string{
		"a.parquet": `[
			{"id":1,"shipdate":"1993-12-31","price":"50.00","discount":"0.05","mode":"AIR"},
			{"id":2,"shipdate":"1994-01-01","price":"12.25","discount":"0.06","mode":"AIR"},
			{"id":3,"shipdate":"1994-05-10","price":"99.95","discount":null,"mode":"AIR"}
		]`,
		"b.parquet": `[
			{"id":4,"shipdate":"1994-12-31","price":"10.50","discount":"0.07","mode":"SHIP"},
			{"id":5,"shipdate":"1995-01-01","price":"40.25","discount":"0.07","mode":"SHIP"},
			{"id":6,"shipdate":"1994-03-01","price":"19.50","discount":"0.05","mode":"RAIL"}
		]`,
	} {
		rec, _, err := array.RecordFromJSON(mem, schema, strings.NewReader(json))
		if err != nil {
			t.Fatal(err)
		}
		defer rec.Release()
		var data bytes.Buffer
		writer, err := pqarrow.NewFileWriter(schema, &data, nil, pqarrow.DefaultWriterProps())
		if err != nil {
			t.Fatal(err)
		}
		if err := writer.Write(rec); err != nil {
			t.Fatal(err)
		}
		if err := writer.Close(); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, file), data.Bytes(), 0600); err != nil {
			t.Fatal(err)
		}
	}
	return compute.WithAllocator(t.Context(), mem), execution.Tables{"shipments": dir, "unrelated": filepath.Join(dir, "missing")}
}

func rows(t *testing.T, ctx context.Context, tables execution.Tables, sql string) []string {
	t.Helper()
	op, err := tables.Query(ctx, sql)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := op.Close(); err != nil {
			t.Error(err)
		}
	}()
	var got []string
	for {
		b, err := op.Next(ctx)
		if err == io.EOF {
			return got
		}
		if err != nil {
			t.Fatal(err)
		}
		if !b.Schema().Equal(op.Schema()) {
			t.Error("batch schema changed")
		}
		for i := range int(b.NumRows()) {
			var fields []string
			for _, col := range b.Columns() {
				fields = append(fields, col.ValueStr(i))
			}
			got = append(got, strings.Join(fields, "|"))
		}
		b.Release()
	}
}

func TestShipmentQuery(t *testing.T) {
	ctx, tables := shipments(t)
	const sql = `SELECT s.id, s.price * (1 - s.discount) AS net,
		CASE WHEN s.mode LIKE 'A%' THEN 'air' ELSE 'sea' END AS route
		FROM shipments s
		WHERE s.shipdate >= DATE '1994-01-01'
		  AND s.shipdate < DATE '1994-01-01' + INTERVAL '1 year'
		  AND s.discount BETWEEN 0.05 AND 0.07
		  AND s.mode IN ('AIR','SHIP')`
	plan, err := tables.Plan(ctx, sql)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("\n%s", plan.Explain())
	if plan.Output.Field(1).Name != "net" || plan.Output.Field(2).Name != "route" ||
		!slices.Equal(plan.First.Columns, []string{"id", "shipdate", "price", "discount", "mode"}) || plan.First.Range == nil {
		t.Fatal("incorrect output schema or pushdown")
	}
	got := rows(t, ctx, tables, sql)
	t.Logf("id|net|route = %v", got)
	if !slices.Equal(got, []string{"2|11.515|air", "4|9.765|sea"}) {
		t.Fatal(got)
	}
}

func TestQueryFilters(t *testing.T) {
	ctx, tables := shipments(t)
	for sql, want := range map[string][]string{
		"SELECT id FROM shipments WHERE NULL":                                nil,
		"SELECT id FROM shipments WHERE id > 3 AND id < 1":                   nil,
		"SELECT id FROM shipments WHERE id = 1 OR id >= 5":                   {"1", "5", "6"},
		"SELECT id FROM shipments WHERE discount IS NULL":                    {"3"},
		"SELECT 42 FROM shipments":                                           {"42", "42", "42", "42", "42", "42"},
		"SELECT s.id, s.id AS copy FROM shipments s WHERE 2 < id AND id < 5": {"3|3", "4|4"},
	} {
		if got := rows(t, ctx, tables, sql); !slices.Equal(got, want) {
			t.Errorf("%s: %v, want %v", sql, got, want)
		}
	}
}

func TestRelationalQueries(t *testing.T) {
	ctx, tables := shipments(t)
	for sql, want := range map[string][]string{
		"SELECT count(*), count(discount), min(mode), max(id), sum(id), avg(id) FROM shipments":                   {"6|5|AIR|6|21|3.5"},
		"SELECT count(*), min(price) FROM shipments WHERE id<0":                                                   {"0|" + array.NullValueStr},
		"SELECT mode FROM shipments GROUP BY mode ORDER BY mode":                                                  {"AIR", "RAIL", "SHIP"},
		"SELECT id FROM shipments ORDER BY price DESC LIMIT 2":                                                    {"3", "1"},
		"SELECT id FROM shipments LIMIT 0":                                                                        nil,
		"SELECT mode, sum(id) AS total FROM shipments GROUP BY mode ORDER BY total DESC, mode LIMIT 2":            {"SHIP|9", "AIR|6"},
		"SELECT mode, 100.00 * sum(id) / count(*) AS pct FROM shipments GROUP BY mode ORDER BY pct DESC":          {"RAIL|600", "SHIP|450", "AIR|200"},
		"SELECT a.id, b.id FROM shipments a JOIN shipments b ON a.mode=b.mode WHERE a.id<b.id ORDER BY a.id,b.id": {"1|2", "1|3", "2|3", "4|5"},
		"SELECT a.id FROM shipments a JOIN shipments b ON a.id=b.id AND a.discount=b.discount ORDER BY 1":         {"1", "2", "4", "5", "6"},
	} {
		if got := rows(t, ctx, tables, sql); !slices.Equal(got, want) {
			t.Errorf("%s: %v, want %v", sql, got, want)
		}
	}
}

func TestRejectInvalidExecution(t *testing.T) {
	ctx, tables := shipments(t)
	for _, sql := range []string{"DELETE FROM shipments", "SELECT unknown FROM shipments", `SELECT * FROM "../shipments"`, "SELECT * FROM unrelated"} {
		if op, err := tables.Query(ctx, sql); op != nil || err == nil {
			t.Errorf("%s: %v", sql, err)
		}
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := tables.Query(cancelled, "SELECT * FROM shipments"); !errors.Is(err, context.Canceled) {
		t.Error(err)
	}
}
