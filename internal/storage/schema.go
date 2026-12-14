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

type Layout struct {
	Rows       int64
	FileGroups []uint32
}

func (l Layout) Groups() int {
	n := 0
	for _, groups := range l.FileGroups {
		n += int(groups)
	}
	return n
}

func Inspect(ctx context.Context, dir string) (*arrow.Schema, int64, error) {
	schema, layout, err := InspectLayout(ctx, dir)
	return schema, layout.Rows, err
}

// InspectLayout reads the footers once for both join sizing and scan splits.
func InspectLayout(ctx context.Context, dir string) (*arrow.Schema, Layout, error) {
	paths, err := tableFiles(ctx, dir)
	if err != nil {
		return nil, Layout{}, err
	}
	var schema *arrow.Schema
	var layout Layout
	for _, path := range paths {
		if err := ctx.Err(); err != nil {
			return nil, Layout{}, err
		}
		f, err := file.OpenParquetFile(path, false)
		if err != nil {
			return nil, Layout{}, fmt.Errorf("inspect %q: %w", path, err)
		}
		layout.Rows += f.NumRows()
		layout.FileGroups = append(layout.FileGroups, uint32(f.NumRowGroups()))
		var current *arrow.Schema
		reader, err := pqarrow.NewFileReader(f, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
		if err == nil {
			current, err = flatSchema(reader)
		}
		if err = errors.Join(err, f.Close()); err != nil {
			return nil, Layout{}, fmt.Errorf("inspect %q: %w", path, err)
		}
		if schema != nil && !schema.Equal(current) {
			return nil, Layout{}, fmt.Errorf("inspect %q: schema differs from the first file", path)
		}
		schema = current
	}
	return schema, layout, nil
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
