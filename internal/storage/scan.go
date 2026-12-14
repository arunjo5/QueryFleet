// Package storage scans flat Parquet tables as streams of Arrow batches.
package storage

import (
	"context"
	"errors"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"queryfleet/internal/operator"
)

// Options describes a table scan. Column names are case-sensitive.
type Options struct {
	Partition *Partition
	Columns   []string         // Output order. Nil means all columns.
	Filter    *Range           // Optional inclusive range, applied before projection.
	Prune     *Range           // Footer-only hint when a downstream operator applies the full predicate.
	BatchSize int64            // Maximum rows per batch. Zero selects 4096.
	Allocator memory.Allocator // Defaults to Arrow's default allocator.
}

// Stats counts row groups and column chunks selected for reading when a file
// opens. RowsDecoded counts rows actually pulled, before the exact filter.
type Stats struct {
	FilesOpened, RowGroupsRead, RowGroupsSkipped int64
	ColumnsRead, RowsDecoded                     int64
}

// Scan is an operator with per-scan diagnostics. Close it even after an error.
type Scan struct {
	output operator.Operator
	source *parquetSource
}

func (s *Scan) Schema() *arrow.Schema { return s.output.Schema() }
func (s *Scan) Stats() Stats          { return s.source.stats }
func (s *Scan) Close() error          { return s.output.Close() }

func (s *Scan) Next(ctx context.Context) (arrow.RecordBatch, error) {
	return s.output.Next(compute.WithAllocator(ctx, s.source.mem))
}

// Open snapshots the filenames in dir and opens the first file to bind the
// schema. Files are read in lexical order, with at most one file open at once.
func Open(ctx context.Context, dir string, opts Options) (*Scan, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if opts.Columns != nil && len(opts.Columns) == 0 {
		return nil, errors.New("scan: empty projection")
	}
	if opts.BatchSize < 0 {
		return nil, errors.New("scan: negative batch size")
	}
	if opts.BatchSize == 0 {
		opts.BatchSize = 4096
	}
	if opts.Allocator == nil {
		opts.Allocator = memory.DefaultAllocator
	}

	paths, err := tableFiles(ctx, dir)
	if err != nil {
		return nil, err
	}
	src := &parquetSource{paths: paths, mem: opts.Allocator, batchSize: opts.BatchSize}
	if opts.Partition != nil {
		if err := src.split(*opts.Partition); err != nil {
			return nil, err
		}
	}
	bounds := opts.Filter
	if opts.Prune != nil {
		if bounds != nil {
			return nil, errors.New("scan: specify either Filter or Prune")
		}
		bounds = opts.Prune
	}
	if bounds != nil {
		// The caller may reuse or edit Options after Open.
		filter := *bounds
		src.filter = &filter
	}
	if err := src.openFile(ctx, opts.Columns); err != nil {
		return nil, errors.Join(err, src.Close())
	}

	// Metadata can rule out groups, but any surviving group may contain both
	// matches and non-matches. Reuse the ordinary operators to finish the scan.
	var output operator.Operator = src
	if opts.Filter != nil {
		output, err = operator.NewFilter(output, src.filter.predicate(src.schema))
		if err != nil {
			return nil, errors.Join(err, src.Close())
		}
	}
	if opts.Columns != nil {
		output, err = operator.NewProject(output, opts.Columns)
		if err != nil {
			return nil, errors.Join(err, src.Close())
		}
	}
	return &Scan{output: output, source: src}, nil
}
