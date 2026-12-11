# QueryFleet

QueryFleet is a SQL engine written in Go for analytical queries over Parquet. It executes queries on one machine using Apache Arrow record batches. The single-node engine matches DuckDB on TPC-H Q1, Q3, Q5, Q6, Q10, Q12 and Q14 at scale factor 1.

## Verify the TPC-H results

Use Go 1.26 or later with cgo enabled and a C compiler such as Clang or GCC for `pg_query_go`. The comparison also needs Python 3.10 or later with `venv` and `pip`. Run this command from the repository root.

```sh
./scripts/test-tpch.sh
```

The first run downloads DuckDB 1.4.4 and its TPC-H extension into an isolated test environment under `data/`. The [generator](scripts/tpch.py) writes four Parquet files per table to `data/tpch-sf1/`. Later runs reuse those files, check all eight table counts and recompute the reference results from the same Parquet files. The local dataset, Python environment and `data/tpch-answers.json` are ignored by Git.

The [integration test](tests/integration/tpch_test.go) runs the [seven SQL files](queries/tpch) through QueryFleet and checks column names, row counts, row order, nulls and each value. Decimals compare exactly at any equivalent scale. Floating-point results must match bit for bit. DuckDB runs in a separate test process and has no role in QueryFleet execution.

## Run the fast tests

The default Go suite uses temporary fixtures and skips the full SF1 comparison. It needs no Python environment or external dataset.

```sh
go test ./...
go test -v -count=1 -run '^TestShipmentQuery$' ./internal/execution
go test -v -count=1 -run '^TestTPCHPlans$' ./internal/planner
```

The [shipment test](internal/execution/query_test.go) reads six synthetic rows from two files. It prints the plan and checks the result of this query.

```sql
SELECT s.id, s.price * (1 - s.discount) AS net,
       CASE WHEN s.mode LIKE 'A%' THEN 'air' ELSE 'sea' END AS route
FROM shipments s
WHERE s.shipdate >= DATE '1994-01-01'
  AND s.shipdate < DATE '1994-01-01' + INTERVAL '1 year'
  AND s.discount BETWEEN 0.05 AND 0.07
  AND s.mode IN ('AIR', 'SHIP')
```

| id | net | route |
| ---: | ---: | --- |
| 2 | 11.515 | air |
| 4 | 9.765 | sea |

The [planning test](internal/planner/tpch_test.go) reads the [seven SQL fixtures](queries/tpch), binds them to representative Arrow schemas and checks operator counts and output columns. It also checks date bounds for Q1 and Q6 and the two supplier join keys in Q5. Run a single plan with `go test -v -run '^TestTPCHPlans$/^q5$' ./internal/planner`.

## How SQL reaches Parquet

```text
SQL SELECT
  → pg_query_go and QueryFleet syntax tree
  → logical plan with resolved names and output types
  → physical plan with selected columns, ranges and operators
  → Parquet scans and table filters
  → inner hash joins and remaining filters
  → hash aggregation → sort → projection → limit
  → Arrow record batches
```

Use [execution.Tables](internal/execution/query.go) to register a Parquet directory for each table, for example `tables := execution.Tables{"lineitem": "data/tpch-sf1/lineitem"}`. Call `tables.Plan(ctx, sql)` and `plan.Explain()` to inspect a plan. Call `tables.Query(ctx, sql)` to stream results. Only operators required by the query appear in its pipeline.

- [Parser](internal/parser/parser.go) accepts one read-only SELECT with a FROM clause. Subqueries, outer joins, windows, DISTINCT and HAVING are outside the supported subset.
- [Logical planning](internal/planner/logical.go) checks table aliases, column scope, expression types, grouping and ORDER BY references. [Physical planning](internal/planner/physical.go) chooses scans, hash join keys and the order of operations.
- [Scalar programs](internal/expression/bind.go) support arithmetic, comparisons, SQL null logic, BETWEEN, IN, prefix LIKE, searched CASE and date arithmetic with day, month or year intervals. Decimal addition, subtraction and multiplication use Decimal128. Division returns Float64 and reports division by zero.
- [Hash joins](internal/operator/join.go) build an index on one input and stream matches from the other. [Hash aggregation](internal/operator/aggregate.go) supports GROUP BY, COUNT, SUM, MIN, MAX and AVG.
- [Sorting](internal/operator/sort.go) supports multiple keys with ASC or DESC and puts nulls last. [LIMIT](internal/operator/limit.go) stops reading at the requested row count.

The hash table, aggregate state and sort input must fit in memory. Distributed execution and disk spilling are unavailable.

For additional checks run `go vet ./...` and `go test -race ./...`. The [design notes](DESIGN.md) explain the tradeoffs behind the implementation.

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

- Run a coordinator and workers with gRPC and Docker Compose. Verify distributed shuffle and query results on four workers.
- Recover lost tasks and shuffle files, then test 100 randomized worker failures per query.
- Benchmark at scale factor 10 on 1, 2, 4 and 8 workers and compare with Spark on the same hardware and files. Publish the raw measurements and reproduction script alongside the results.
