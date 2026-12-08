package storage_test

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"

	"queryfleet/internal/storage"
)

// A small, synthetic slice of the lineitem schema. The date is required for
// filtering, but neither the date nor the comment belongs in the output.
func TestLineitemScan(t *testing.T) {
	dir := t.TempDir()
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "l_orderkey", Type: arrow.PrimitiveTypes.Int64},
		{Name: "l_comment", Type: arrow.BinaryTypes.String},
		{Name: "l_shipdate", Type: arrow.FixedWidthTypes.Date32},
		{Name: "l_extendedprice", Type: &arrow.Decimal128Type{Precision: 15, Scale: 2}},
	}, nil)
	writeFile(t, filepath.Join(dir, "part-0.parquet"), schema, true,
		`[{"l_orderkey":1,"l_shipdate":"1993-06-11","l_extendedprice":"19.49","l_comment":"old"}]`,
		`[{"l_orderkey":2,"l_shipdate":"1993-12-31","l_extendedprice":"10.00","l_comment":"outside"},
		  {"l_orderkey":3,"l_shipdate":"1994-01-01","l_extendedprice":"20.75","l_comment":"first"}]`)
	writeFile(t, filepath.Join(dir, "part-1.parquet"), schema, true,
		`[{"l_orderkey":4,"l_shipdate":"1994-12-31","l_extendedprice":"31.99","l_comment":"last"},
		  {"l_orderkey":5,"l_shipdate":"1995-01-01","l_extendedprice":"40.25","l_comment":"outside"}]`)

	day := func(year int) int64 {
		return int64(arrow.Date32FromTime(time.Date(year, 1, 1, 0, 0, 0, 0, time.UTC)))
	}
	scan := openScan(t, dir, storage.Options{
		Columns: []string{"l_orderkey", "l_extendedprice"},
		Filter:  &storage.Range{Column: "l_shipdate", Min: day(1994), Max: day(1995) - 1},
	})
	checkRows(t, scan, 2, "3|20.75", "4|31.99")
	want := storage.Stats{FilesOpened: 2, RowGroupsRead: 2, RowGroupsSkipped: 1, ColumnsRead: 6, RowsDecoded: 4}
	if got := scan.Stats(); got != want {
		t.Errorf("stats = %+v, want %+v", got, want)
	}
	t.Logf("1994 shipments, scan statistics: %+v", scan.Stats())
}
