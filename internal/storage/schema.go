package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

func tableFiles(ctx context.Context, dir string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var paths []string
	for _, entry := range entries {
		if entry.Type().IsRegular() && strings.HasSuffix(entry.Name(), ".parquet") {
			paths = append(paths, filepath.Join(dir, entry.Name()))
		}
	}
	if len(paths) == 0 {
		return nil, fmt.Errorf("scan %q: no Parquet files", dir)
	}
	return paths, nil
}

// Inspect reads the schema from the first footer and sums footer row counts
// for the join planner. No data pages or Arrow batches are decoded.
func Inspect(ctx context.Context, dir string) (*arrow.Schema, int64, error) {
	paths, err := tableFiles(ctx, dir)
	if err != nil {
		return nil, 0, err
	}
	var schema *arrow.Schema
	var rows int64
	for i, path := range paths {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		f, err := file.OpenParquetFile(path, false)
		if err != nil {
			return nil, 0, fmt.Errorf("inspect %q: %w", path, err)
		}
		rows += f.NumRows()
		if i == 0 {
			var reader *pqarrow.FileReader
			reader, err = pqarrow.NewFileReader(f, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
			if err == nil {
				schema, err = flatSchema(reader)
			}
		}
		if err = errors.Join(err, f.Close()); err != nil {
			return nil, 0, err
		}
	}
	return schema, rows, nil
}

func flatSchema(reader *pqarrow.FileReader) (*arrow.Schema, error) {
	// Parquet addresses leaf columns. On a flat TPC-H table each field maps
	// to exactly one leaf, so its schema position is also its physical index.
	fields := make([]arrow.Field, len(reader.Manifest.Fields))
	for i, field := range reader.Manifest.Fields {
		if !field.IsLeaf() {
			return nil, fmt.Errorf("nested column %q is unsupported", field.Field.Name)
		}
		fields[i] = *field.Field
	}
	return arrow.NewSchema(fields, reader.Manifest.SchemaMeta), nil
}
