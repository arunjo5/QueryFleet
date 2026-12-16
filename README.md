# QueryFleet

QueryFleet is a distributed SQL engine written in Go for analytical queries over Parquet. A coordinator splits each query into tasks. Workers scan different row groups, exchange intermediate results over gRPC and run joins and aggregations on Apache Arrow record batches.

QueryFleet matches DuckDB on TPC-H Q1, Q3, Q5, Q6, Q10, Q12 and Q14 at scale factor 1, both locally and on clusters of four or eight workers. It also returned the correct rows in [700 trials with a worker killed mid-query](#randomized-worker-failures).

## Run a cluster

With Docker Compose v2 and a running Docker engine, use these commands from the repository root. The first command generates the sample data and checks the local engine. See [test prerequisites](#verify-the-tpc-h-results) below.

```sh
./scripts/test-tpch.sh
docker compose up --build -d --scale worker=4
docker compose exec -T coordinator coordinator -status -wait-workers 4 -timeout 45s
docker compose exec -T coordinator coordinator -query - < queries/tpch/q5.sql
docker compose exec -T coordinator coordinator -status
docker compose down
```

The first `coordinator` in each `exec` command names the container service. The second runs its binary in client mode. Queries print CSV, and status prints the live workers, active tasks and last 128 completed tasks as JSON.

To trace a partition, group the task records by `queryId`, `stageId` and `partition`. Each execution has its own `id` and an `attempt` number starting at 1. A retry keeps the same query, stage and partition. `report.shuffleBytes` counts bytes written to local IPC files. `report.remoteRows` counts rows read from other workers, excluding reads from the same worker.

To use existing Parquet data, skip the generation command and set `QUERYFLEET_DATA` to a directory containing one subdirectory per table. Compose mounts it read-only at `/data` in every container. The coordinator listens on host port `127.0.0.1:50051` by default. Set `QUERYFLEET_PORT` to change the port. Keep the cluster on a trusted network because its gRPC connections are unauthenticated and unencrypted.

### Run the binaries directly

Build with `go build -o bin/ ./cmd/...`. With the sample data in place, start `bin/coordinator` and `bin/worker` in separate terminals. In a third terminal, run the client.

```sh
bin/coordinator -status -wait-workers 1 -timeout 10s
bin/coordinator -query 'SELECT n_name FROM nation ORDER BY n_name LIMIT 3'
```

Both servers accept `-data` and `-listen`. Additional local workers need distinct ports, for example `bin/worker -listen 127.0.0.1:50053`. Workers write shuffle files under the OS temporary directory by default. Use `-shuffle-dir` to choose a writable parent directory. The client accepts `-addr` and the worker accepts `-coordinator` to select a coordinator address.

## Verify the TPC-H results

Use Go 1.26 or later with cgo enabled and a C compiler such as Clang or GCC for `pg_query_go`. The comparison also needs Python 3.10 or later with `venv` and `pip`. Run this command from the repository root.

```sh
./scripts/test-tpch.sh
```

Run the local and distributed comparisons together with Docker Compose.

```sh
./scripts/test-tpch.sh --cluster
```

The script starts an isolated four-worker cluster on a temporary port and tears it down afterward. For each query, the test checks that all four workers participated, shuffle files were written, and workers read rows from peers. It also checks the dimension table broadcasts in Q5 and Q10. Set `QUERYFLEET_WORKERS` to change the worker count. With one worker, QueryFleet executes the full plan directly.

To exercise worker recovery without Docker, run the following command.

```sh
./scripts/test-tpch.sh --recovery
```

For each query, the test starts a gRPC coordinator and four local worker processes, submits the SQL once and kills a worker with a running task. It checks that a survivor retries the interrupted partition and the result matches DuckDB. For the five join queries, the victim also owns a completed shuffle partition. The test checks that a survivor rebuilds that partition and that unrelated partitions run only once.

### Randomized worker failures

In the [recorded SF1 run](results/chaos-sf1.csv), all seven queries passed 100 trials each. Of the 700 kills, 688 interrupted a running task and 12 removed a shuffle output that had just finished. In every trial, another worker completed the affected partition and the original query returned the correct rows.

The [chaos test](tests/integration/chaos_test.go) uses eight local worker processes on one machine and needs no Docker setup.

```sh
./scripts/test-tpch.sh --chaos
```

For each query, three successful runs without failures establish a timing window. Each trial starts a fresh cluster and submits the SQL once. The test waits for a random delay up to 80% of the shortest time to the first result, then sends SIGKILL to a randomly selected busy worker. It checks the process exit signal, the successful retry of the same partition on a survivor and the complete result against DuckDB. A missed kill or failed check stops the run.

The script prints the paths to the full log and a CSV under `data/`. Each CSV row identifies the query, trial, requested delay, observed kill time, victim and retry. Both times are in microseconds from query submission. If a task finished just before the kill, its `original_state` is `succeeded` and a survivor must still have rebuilt its output.

The default seed is 42. It controls the random draws, while execution time and worker assignments can vary. For a shorter check with a different seed, run `QUERYFLEET_CHAOS_RUNS=2 QUERYFLEET_CHAOS_SEED=17 ./scripts/test-tpch.sh --chaos`.

### Data and comparison rules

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

## Architecture

```text
Client ── SQL ──────► Coordinator ── partition tasks ──► Workers
       ◄─ Arrow IPC ───────────────◄─ Arrow IPC ───────────┘

              Worker A                         Worker B
            Parquet scan                     Parquet scan
                 │                                │
           local IPC files ◄── gRPC Fetch ──► local IPC files
```

1. The [coordinator](internal/cluster/coordinator.go) reads Parquet footers and builds a [physical plan](internal/planner/physical.go). The [stage planner](internal/stages/plan.go) splits it where rows must move between workers.
2. The [scheduler](internal/scheduler/scheduler.go) assigns one task per partition and rotates through available workers. Each worker runs one task at a time and can serve shuffle requests while busy.
3. Workers scan disjoint [row group ranges](internal/storage/partition.go). Large joins hash both sides on all equality keys. For a small dimension table, one worker scans the table and every join task fetches a copy.
4. Workers [aggregate locally](internal/operator/partial.go) before shuffling partial results by group key. The next tasks merge matching groups. A global aggregate such as Q6 sends its partial sums straight to one worker.
5. One worker gathers the output, applies any global sort and limit, and streams [Arrow IPC](internal/stream) through the coordinator. The command-line client converts the batches to CSV.

Each [shuffle](internal/shuffle) producer writes local files. Consumers fetch them directly over gRPC after every producer in the upstream stage succeeds. Within a query, each pair of workers reuses a connection across shuffle fetches. The coordinator requests cleanup when the query ends. A hard kill can leave files in the dead worker's private scratch directory.

### Worker recovery

Workers send heartbeats every two seconds. A disconnect or ten seconds of silence interrupts affected tasks. The [coordinator](internal/cluster/recovery.go) keeps the original partition count, reassigns unfinished work and rebuilds missing shuffle files from their inputs as needed. If the result worker dies mid-stream, the coordinator verifies the bytes already sent before forwarding the remaining bytes from the retry.

Recovery requires a live coordinator, at least one surviving worker and unchanged Parquet files. Each partition gets up to four attempts including its first execution. SQL errors and client cancellation end the query immediately.

### How SQL reaches Parquet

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

Each partition's hash tables and aggregate state must fit in worker memory. The final worker must be able to hold all rows needed for a global sort. Only exchange data is written to disk.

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

- Benchmark at scale factor 10 on 1, 2, 4 and 8 workers and compare with Spark on the same hardware and files. Publish the raw measurements and reproduction script alongside the results.
