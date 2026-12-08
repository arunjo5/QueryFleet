# QueryFleet

QueryFleet is a distributed SQL engine in development, written in Go for analytical queries over Parquet. **Stage 1 of 8** implements the local read path. It scans a directory of Parquet files, filters Arrow record batches and projects columns. SQL parsing and planning start in Stage 2.

## Run Stage 1

Use Go 1.26 or later. The tests create small, temporary Parquet files with Apache Arrow Go. They run without an external database, Docker or a downloaded dataset.

```sh
go test ./...
go test -v -count=1 -run '^TestLineitemScan$' ./internal/storage
```

The second command runs a [worked example](internal/storage/lineitem_test.go) on five synthetic shipments in two files. The scan requests the order key and price for shipments in 1994. It skips a row group from 1993, decodes four rows and returns two.

| l_orderkey | l_extendedprice |
| ---: | ---: |
| 3 | 20.75 |
| 4 | 31.99 |

The date column is read for filtering and dropped from the result. The comment column is never decoded. The test prints the scan counters and checks the rows above. This fixture covers the scan path only. Full TPC-H comparison with DuckDB is scheduled for Stage 3.

For additional checks, run the following from the repository root. The race detector requires a working C toolchain.

```sh
go vet ./...
go test -race ./...
go test -cover ./...
```

## How a scan works

```text
Table directory
  └─ Parquet footers     select row groups and required physical columns
       └─ Arrow batches  decode one file at a time
            └─ Filter    retain rows whose predicate is true
                 └─ Project    share arrays in the requested column order
```

Start with [the operator contract](internal/operator/operator.go) and [storage.Open](internal/storage/scan.go). Each call to `Next(ctx)` returns one owned batch or an error. Release each batch after use, finish on `io.EOF` and close the outermost operator even when stopping early. [DESIGN.md](DESIGN.md) explains ownership, pruning and the alternatives considered.

- A table is one directory of regular `*.parquet` files with matching flat schemas. The scanner visits files in filename order and opens later files on demand.
- `Columns` selects names in output order. Omit it to read all columns. `BatchSize` defaults to 4,096 rows.
- `Filter` accepts one inclusive range over a signed 32-bit integer, signed 64-bit integer or Arrow Date32. The general filter operator also accepts a Go function that produces a nullable Boolean mask.
- `Stats()` reports files opened, row groups selected and skipped, selected column chunks, and rows decoded before filtering. Selection counts reflect the footer plan even if the caller stops early.

## Roadmap

| Stage | Review milestone |
| --- | --- |
| 1 | Parquet storage, Arrow batches, scan, filter and projection |
| 2 | SQL parsing, expressions and planning |
| 3 | Joins, aggregates, sort and limit. Compare Q1, Q3, Q5, Q6, Q10, Q12 and Q14 with DuckDB at SF1 |
| 4 | Coordinator and worker binaries, gRPC, scheduling and Compose |
| 5 | Distributed shuffle and four-worker correctness |
| 6 | Failure detection, retries and lost shuffle recovery |
| 7 | 100 randomized worker failures per query |
| 8 | SF10 measurements on 1, 2, 4 and 8 workers and a same-hardware Spark comparison |

Benchmark results will be published with the reproduction script and raw measurements in Stage 8.
