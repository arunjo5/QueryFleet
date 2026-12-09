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

// Inspect reads only the first footer. Planning needs a schema before it can
// choose physical columns. Execution validates the other files as usual.
func Inspect(ctx context.Context, dir string) (*arrow.Schema, error) {
	paths, err := tableFiles(ctx, dir)
	if err != nil {
		return nil, err
	}
	f, err := file.OpenParquetFile(paths[0], false)
	if err != nil {
		return nil, err
	}
	reader, err := pqarrow.NewFileReader(f, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	schema, err := flatSchema(reader)
	return schema, errors.Join(err, f.Close())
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
