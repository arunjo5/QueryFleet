package integration_test

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/big"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"

	"queryfleet/internal/execution"
)

// DuckDB runs in a separate Python process before this test. QueryFleet only
// receives SQL and Parquet paths. The answers stay on the assertion side.
type answer struct {
	SQL     string
	Columns []string
	Rows    [][]*string
}

func TestTPCHSF1(t *testing.T) {
	root := os.Getenv("QUERYFLEET_SF1")
	if root == "" {
		t.Skip("run ./scripts/test-tpch.sh to generate and verify SF1")
	}
	data, err := os.ReadFile(filepath.Join(root, "tpch-answers.json"))
	if err != nil {
		t.Fatal(err)
	}
	var answers map[string]answer
	if err := json.Unmarshal(data, &answers); err != nil {
		t.Fatal(err)
	}
	tables := execution.Tables{}
	for _, name := range []string{"region", "nation", "supplier", "customer", "orders", "lineitem", "part", "partsupp"} {
		tables[name] = filepath.Join(root, "tpch-sf1", name)
	}
	for _, name := range []string{"q1", "q3", "q5", "q6", "q10", "q12", "q14"} {
		t.Run(name, func(t *testing.T) {
			sql, err := os.ReadFile(filepath.Join("..", "..", "queries", "tpch", name+".sql"))
			if err != nil {
				t.Fatal(err)
			}
			want, ok := answers[name]
			if !ok || want.SQL != string(sql) || len(want.Rows) == 0 {
				t.Fatal("missing or stale oracle output; rerun scripts/test-tpch.sh")
			}
			op, err := tables.Query(t.Context(), string(sql))
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := op.Close(); err != nil {
					t.Error(err)
				}
			}()
			if op.Schema().NumFields() != len(want.Columns) {
				t.Fatalf("unexpected schema %s", op.Schema())
			}
			for i, name := range want.Columns {
				if got := op.Schema().Field(i).Name; got != name {
					t.Fatalf("column %d = %s, want %s", i, got, name)
				}
			}
			// Every multirow fixture specifies ORDER BY. Compare the stream in
			// order so a broken sort or limit cannot pass as a matching set.
			n := 0
			for {
				b, err := op.Next(t.Context())
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				err = compareBatch(b, n, want)
				n += int(b.NumRows())
				b.Release()
				if err != nil {
					t.Fatal(err)
				}
			}
			if n != len(want.Rows) {
				t.Fatalf("got %d rows, want %d", n, len(want.Rows))
			}
			t.Logf("matched DuckDB (rows=%d, columns=%d)", n, len(want.Columns))
		})
	}
}

func compareBatch(b arrow.RecordBatch, offset int, want answer) error {
	for i := range int(b.NumRows()) {
		if offset+i >= len(want.Rows) {
			return fmt.Errorf("extra row at position %d", offset+i+1)
		}
		expected := want.Rows[offset+i]
		if len(expected) != int(b.NumCols()) {
			return fmt.Errorf("wrong column count for row %d", offset+i+1)
		}
		for j, col := range b.Columns() {
			cell := expected[j]
			if cell == nil && col.IsNull(i) {
				continue
			}
			if cell == nil || col.IsNull(i) {
				return fmt.Errorf("row %d %s: null mismatch", offset+i+1, b.ColumnName(j))
			}
			if !equalValue(col, i, *cell) {
				return fmt.Errorf("row %d %s: got %q, DuckDB returned %q", offset+i+1, b.ColumnName(j), col.ValueStr(i), *cell)
			}
		}
	}
	return nil
}

func equalValue(col arrow.Array, i int, want string) bool {
	switch a := col.(type) {
	case *array.Decimal128:
		// Preserve every digit, allowing only different trailing zeroes.
		scale := a.DataType().(*arrow.Decimal128Type).Scale
		got := a.Value(i).ToString(scale)
		x, ok := new(big.Rat).SetString(got)
		y, valid := new(big.Rat).SetString(want)
		return ok && valid && x.Cmp(y) == 0
	case *array.Float64:
		// Python emits round-trip float strings. Require identical binary64 bits.
		v, err := strconv.ParseFloat(want, 64)
		return err == nil && math.Float64bits(a.Value(i)) == math.Float64bits(v)
	default:
		return col.ValueStr(i) == want
	}
}
