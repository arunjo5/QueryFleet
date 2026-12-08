package storage

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
)

// parquetSource reads only the physical columns the pipeline needs, once per
// distinct column, even when the output repeats one or hides the filter key.
type parquetSource struct {
	paths     []string
	mem       memory.Allocator
	batchSize int64
	filter    *Range
	stats     Stats

	table, schema *arrow.Schema // Full file schema and physical projection.
	columns       []int
	filterIndex   int // Physical index in the file, not in the projected batch.

	file   *file.Reader
	reader pqarrow.RecordReader
}

func (s *parquetSource) Schema() *arrow.Schema { return s.schema }

func (s *parquetSource) bind(table *arrow.Schema, names []string) error {
	if s.table != nil {
		if !s.table.Equal(table) {
			return errors.New("schema differs from the first file")
		}
		return nil
	}
	s.table = table
	needed := make(map[string]bool)
	for _, name := range names {
		if len(table.FieldIndices(name)) != 1 {
			return fmt.Errorf("missing or ambiguous column %q", name)
		}
		needed[name] = true
	}
	if s.filter != nil {
		index, err := s.filter.bind(table)
		if err != nil {
			return err
		}
		s.filterIndex = index
		needed[s.filter.Column] = true
	}

	var fields []arrow.Field
	for i, field := range table.Fields() {
		if names == nil || needed[field.Name] {
			s.columns = append(s.columns, i)
			fields = append(fields, field)
		}
	}
	md := table.Metadata()
	s.schema = arrow.NewSchema(fields, &md)
	return nil
}

func (s *parquetSource) openFile(ctx context.Context, names []string) error {
	path := s.paths[0]
	f, err := file.OpenParquetFile(path, false)
	if err != nil {
		return fmt.Errorf("open %q: %w", path, err)
	}
	s.file = f
	s.stats.FilesOpened++
	if err := s.prepare(ctx, names); err != nil {
		return fmt.Errorf("scan %q: %w", path, err)
	}
	return nil
}

func (s *parquetSource) prepare(ctx context.Context, names []string) error {
	props := pqarrow.ArrowReadProperties{BatchSize: s.batchSize}
	reader, err := pqarrow.NewFileReader(s.file, props, s.mem)
	if err != nil {
		return err
	}
	// Parquet addresses leaf columns. On a flat TPC-H table each field maps
	// to exactly one leaf, so its schema position is also its physical index.
	fields := make([]arrow.Field, len(reader.Manifest.Fields))
	for i, field := range reader.Manifest.Fields {
		if !field.IsLeaf() {
			return fmt.Errorf("nested column %q is unsupported", field.Field.Name)
		}
		fields[i] = *field.Field
	}
	if err := s.bind(arrow.NewSchema(fields, reader.Manifest.SchemaMeta), names); err != nil {
		return err
	}

	groups := make([]int, 0, s.file.NumRowGroups())
	for i := range s.file.NumRowGroups() {
		if err := ctx.Err(); err != nil {
			return err
		}
		group := s.file.MetaData().RowGroup(i)
		if group.NumRows() == 0 || (s.filter != nil && s.filter.excludes(group, s.filterIndex)) {
			s.stats.RowGroupsSkipped++
			continue
		}
		groups = append(groups, i)
	}
	// A nil group list means "all" to Arrow. Never create a reader if every
	// group was pruned, including when the first file contains no rows.
	if len(groups) == 0 {
		return nil
	}
	s.reader, err = reader.GetRecordReader(ctx, s.columns, groups)
	if err != nil {
		return err
	}
	s.stats.RowGroupsRead += int64(len(groups))
	s.stats.ColumnsRead += int64(len(groups)) * int64(len(s.columns))
	return nil
}

func (s *parquetSource) Next(ctx context.Context) (arrow.RecordBatch, error) {
	for len(s.paths) > 0 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if s.file == nil {
			if err := s.openFile(ctx, nil); err != nil {
				return nil, errors.Join(err, s.Close())
			}
		}
		if s.reader != nil {
			if s.reader.Next() {
				// The reader owns its current batch until Next or Release.
				// Give our caller an independent reference.
				batch := s.reader.RecordBatch()
				batch.Retain()
				s.stats.RowsDecoded += batch.NumRows()
				return batch, nil
			}
			if err := s.reader.Err(); err != nil {
				return nil, errors.Join(fmt.Errorf("read %q: %w", s.paths[0], err), s.Close())
			}
		}
		if err := s.closeFile(); err != nil {
			return nil, errors.Join(err, s.Close())
		}
		s.paths = s.paths[1:]
	}
	return nil, io.EOF
}

func (s *parquetSource) closeFile() error {
	if s.reader != nil {
		s.reader.Release()
		s.reader = nil
	}
	if s.file != nil {
		f := s.file
		s.file = nil
		return f.Close()
	}
	return nil
}

func (s *parquetSource) Close() error {
	s.paths = nil
	return s.closeFile()
}
