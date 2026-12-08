package storage_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/apache/arrow-go/v18/parquet/file"

	"queryfleet/internal/storage"
)

// Counters alone would not catch a scan that asks Arrow to decode everything.
// Destroy one page in an excluded group and one in an unselected column. The
// footer remains intact, so a scan with both pushdowns can still succeed.
func TestScanDoesNotDecodeExcludedPages(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "items.parquet")
	writeFile(t, path, items, true,
		`[{"id":1,"qty":1,"unused":"first"}]`,
		`[{"id":2,"qty":5,"unused":"second"}]`)

	f, err := file.OpenParquetFile(path, false)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, page := range [][2]int{{0, 0}, {1, 3}} {
		chunk, err := f.MetaData().RowGroup(page[0]).ColumnChunk(page[1])
		if err != nil {
			t.Fatal(err)
		}
		// A zero byte ends a Thrift struct before the required header fields.
		data[chunk.DataPageOffset()] = 0
	}
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}

	filter := &storage.Range{Column: "qty", Min: 5, Max: 5}
	scan := openScan(t, dir, storage.Options{Columns: []string{"id"}, Filter: filter})
	checkRows(t, scan, 1, "2")
	// Controls exercise each damaged page separately.
	expectScanError(t, dir, storage.Options{Columns: []string{"id"}})
	expectScanError(t, dir, storage.Options{Columns: []string{"unused"}, Filter: filter})
}
