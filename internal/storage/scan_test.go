package storage_test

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
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"queryfleet/internal/storage"
)

var items = arrow.NewSchema([]arrow.Field{
	{Name: "id", Type: arrow.PrimitiveTypes.Int64},
	{Name: "qty", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
	{Name: "label", Type: arrow.BinaryTypes.String, Nullable: true},
	{Name: "unused", Type: arrow.BinaryTypes.String, Nullable: true},
}, nil)

// Each JSON array becomes one row group so the expected pruning is explicit.
func writeFile(t *testing.T, path string, schema *arrow.Schema, stats bool, groups ...string) {
	t.Helper()
	var buf bytes.Buffer
	props := parquet.NewWriterProperties(parquet.WithStats(stats))
	w, err := pqarrow.NewFileWriter(schema, &buf, props, pqarrow.DefaultWriterProps())
	if err != nil {
		t.Fatal(err)
	}
	for _, group := range groups {
		rec, _, err := array.RecordFromJSON(memory.DefaultAllocator, schema, strings.NewReader(group))
		if err != nil {
			t.Fatal(err)
		}
		err = w.Write(rec)
		rec.Release()
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, buf.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
}

func openScan(t *testing.T, dir string, opts storage.Options) *storage.Scan {
	t.Helper()
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	t.Cleanup(func() { mem.AssertSize(t, 0) })
	opts.Allocator = mem
	s, err := storage.Open(t.Context(), dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return s
}

func checkRows(t *testing.T, s *storage.Scan, maxBatch int64, want ...string) {
	t.Helper()
	var got []string
	for {
		b, err := s.Next(t.Context())
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if !s.Schema().Equal(b.Schema()) || b.NumRows() == 0 || b.NumRows() > maxBatch {
			t.Errorf("unexpected batch with %d rows and schema %v", b.NumRows(), b.Schema())
		}
		for row := 0; row < int(b.NumRows()); row++ {
			var fields []string
			for _, col := range b.Columns() {
				fields = append(fields, col.ValueStr(row))
			}
			got = append(got, strings.Join(fields, "|"))
		}
		b.Release()
	}
	if !slices.Equal(got, want) {
		t.Errorf("rows = %q, want %q", got, want)
	}
}

func TestScanPushdown(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "b.parquet"), items, true,
		`[{"id":5,"qty":5,"label":"last"}]`,
		`[{"id":6,"qty":6}]`)
	writeFile(t, filepath.Join(dir, "a.parquet"), items, true,
		`[{"id":0,"qty":1}]`,
		`[{"id":1,"qty":2},{"id":2,"qty":3,"label":"first"},{"id":3,"qty":null},{"id":4,"qty":4}]`)
	// A completely pruned first file must not terminate the table scan.
	writeFile(t, filepath.Join(dir, "0.parquet"), items, true, `[{"id":-1,"qty":null}]`)
	if err := os.WriteFile(filepath.Join(dir, "_SUCCESS"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	s := openScan(t, dir, storage.Options{
		Columns: []string{"label", "id"}, BatchSize: 1,
		Filter: &storage.Range{Column: "qty", Min: 3, Max: 5},
	})
	if sc := s.Schema(); sc.NumFields() != 2 || sc.Field(0).Name != "label" || sc.Field(1).Name != "id" {
		t.Fatalf("unexpected projection %v", sc)
	}
	checkRows(t, s, 1, "first|2", array.NullValueStr+"|4", "last|5")
	// Two groups need id, label and the hidden qty column. Neither needs unused.
	want := storage.Stats{FilesOpened: 3, RowGroupsRead: 2, RowGroupsSkipped: 3, ColumnsRead: 6, RowsDecoded: 5}
	if got := s.Stats(); got != want {
		t.Errorf("stats = %+v, want %+v", got, want)
	}
}

func TestScanInt64Boundaries(t *testing.T) {
	dir := t.TempDir()
	// Adjacent integers above 2^53 must remain distinct through pruning and filtering.
	writeFile(t, filepath.Join(dir, "part.parquet"), items, true,
		`[{"id":9007199254740992}]`, `[{"id":9007199254740993},{"id":9007199254740994}]`)
	const key = 9007199254740993
	s := openScan(t, dir, storage.Options{
		Columns: []string{"id", "id"}, Filter: &storage.Range{Column: "id", Min: key, Max: key},
	})
	checkRows(t, s, 2, "9007199254740993|9007199254740993")
	if got := s.Stats(); got.RowGroupsSkipped != 1 || got.ColumnsRead != 1 {
		t.Errorf("expected a single physical read for repeated id, got %+v", got)
	}
}

func TestScanWithoutStatistics(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "part.parquet"), items, false,
		`[{"id":1}]`, `[{"id":2},{"id":3}]`)
	s := openScan(t, dir, storage.Options{
		Columns: []string{"id"}, Filter: &storage.Range{Column: "id", Min: 2, Max: 2},
	})
	checkRows(t, s, 3, "2")
	if got := s.Stats(); got.RowGroupsSkipped != 0 || got.RowsDecoded != 3 || got.ColumnsRead != 2 {
		t.Errorf("missing stats must fall back to exact filtering, got %+v", got)
	}
}

func TestScanDateRange(t *testing.T) {
	dir := t.TempDir()
	schema := arrow.NewSchema([]arrow.Field{{Name: "day", Type: arrow.FixedWidthTypes.Date32}}, nil)
	writeFile(t, filepath.Join(dir, "part.parquet"), schema, true,
		`[{"day":"1969-12-31"},{"day":"1970-01-01"}]`, `[{"day":"1970-01-02"}]`)
	s := openScan(t, dir, storage.Options{Filter: &storage.Range{Column: "day", Min: -1, Max: -1}})
	checkRows(t, s, 2, "1969-12-31")
	if s.Stats().RowGroupsSkipped != 1 {
		t.Errorf("expected to skip later dates, got %+v", s.Stats())
	}
}

func TestScanCancellationAndEarlyClose(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "part.parquet"), items, true, `[{"id":1},{"id":2}]`)
	s := openScan(t, dir, storage.Options{BatchSize: 1})
	b, err := s.Next(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer b.Release()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := s.Next(ctx); !errors.Is(err, context.Canceled) {
		t.Errorf("Next after cancellation = %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Next(t.Context()); !errors.Is(err, io.EOF) {
		t.Errorf("Next after close = %v", err)
	}
	// The caller's reference must outlive the underlying Parquet reader.
	if b.NumCols() != 4 || b.Column(0).ValueStr(0) != "1" {
		t.Error("caller-owned batch changed after close")
	}
}

func TestScanRejectsInvalidInput(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "a.parquet"), items, true, `[{"id":1}]`)
	for name, opts := range map[string]storage.Options{
		"empty projection":           {Columns: []string{}},
		"missing column":             {Columns: []string{"missing"}},
		"negative batch size":        {BatchSize: -1},
		"unknown predicate column":   {Filter: &storage.Range{Column: "missing"}},
		"unsupported predicate type": {Filter: &storage.Range{Column: "label"}},
		"reversed range":             {Filter: &storage.Range{Column: "qty", Min: 2, Max: 1}},
	} {
		t.Run(name, func(t *testing.T) {
			expectScanError(t, dir, opts)
		})
	}
	expectScanError(t, t.TempDir(), storage.Options{})
	other := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int32}}, nil)
	writeFile(t, filepath.Join(dir, "b.parquet"), other, true, `[{"id":2}]`)
	expectScanError(t, dir, storage.Options{})
	if _, _, err := storage.InspectLayout(t.Context(), dir); err == nil {
		t.Fatal("would split incompatible files across workers")
	}
}

// Later files may be opened lazily, so check both construction and iteration.
func expectScanError(t *testing.T, dir string, opts storage.Options) {
	t.Helper()
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	opts.Allocator = mem
	s, err := storage.Open(t.Context(), dir, opts)
	if err != nil {
		return
	}
	defer s.Close()
	for {
		b, err := s.Next(t.Context())
		if errors.Is(err, io.EOF) {
			t.Fatal("scan accepted invalid input")
		}
		if err != nil {
			return
		}
		b.Release()
	}
}

func TestPruneOnlyLeavesExactFilteringToCaller(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "part.parquet"), items, true,
		`[{"id":1}]`, `[{"id":2},{"id":3}]`)
	schema, count, err := storage.Inspect(t.Context(), dir)
	if err != nil || count != 3 || schema.NumFields() != 4 {
		t.Fatalf("inspect: %v, %v", schema, err)
	}
	r := &storage.Range{Column: "id", Min: 3, Max: 3}
	s := openScan(t, dir, storage.Options{Columns: []string{"id"}, Prune: r})
	// Row 2 shares a row group with row 3. Only the SQL filter removes it.
	checkRows(t, s, 2, "2", "3")
	if s.Stats().RowGroupsSkipped != 1 {
		t.Errorf("stats: %+v", s.Stats())
	}
	expectScanError(t, dir, storage.Options{Filter: r, Prune: r})
}

func TestRowGroupPartitions(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "a.parquet"), items, true, `[{"id":1}]`, `[{"id":2}]`, `[{"id":3}]`)
	writeFile(t, filepath.Join(dir, "b.parquet"), items, true, `[{"id":4},{"id":5}]`, `[{"id":6}]`)
	_, layout, err := storage.InspectLayout(t.Context(), dir)
	if err != nil || layout.Rows != 6 || !slices.Equal(layout.FileGroups, []uint32{3, 2}) {
		t.Fatal(layout, err)
	}
	for _, width := range []int{1, 2, 4, 8} {
		var got []string
		var read, skipped int64
		for i := range width {
			scan := openScan(t, dir, storage.Options{Partition: &storage.Partition{Layout: layout, Index: i, Count: width}, Columns: []string{"id"}, Prune: &storage.Range{Column: "id", Min: 2, Max: 6}})
			for {
				b, err := scan.Next(t.Context())
				if err == io.EOF {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				for j := range int(b.NumRows()) {
					got = append(got, b.Column(0).ValueStr(j))
				}
				b.Release()
			}
			read += scan.Stats().RowGroupsRead
			skipped += scan.Stats().RowGroupsSkipped
			scan.Close()
		}
		if !slices.Equal(got, []string{"2", "3", "4", "5", "6"}) || read != 4 || skipped != 1 {
			t.Fatalf("width %d: %v, read=%d skipped=%d", width, got, read, skipped)
		}
	}
	for _, bad := range []storage.Partition{{Layout: layout, Count: 2, Index: 2}, {Layout: layout, Count: 0}, {Count: 1}, {Layout: storage.Layout{FileGroups: []uint32{4, 2}}, Count: 1}} {
		if s, err := storage.Open(t.Context(), dir, storage.Options{Partition: &bad}); err == nil {
			s.Close()
			t.Fatal("accepted invalid partition", bad)
		}
	}
}
