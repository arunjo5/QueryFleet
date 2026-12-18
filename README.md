# QueryFleet

QueryFleet is a distributed SQL engine written in Go. A coordinator plans queries over Parquet files. Workers process Apache Arrow batches and exchange data directly over gRPC.

- **[7 TPC-H queries](queries/tpch)** matched DuckDB at scale factors 1 and 10.
- **4.40× speedup** from 1 to 8 workers on one machine. [Total SF10 runtime](#sf10-benchmarks) fell from 63.54s to 14.44s.
- **[700 of 700 recovery tests](results/chaos-sf1.csv) passed** at SF1. Each test killed a random worker while a query was running.

## Quick start

Use Docker Compose v2, Go 1.26+ with cgo and a C compiler, and Python 3.10+ with `venv` and `pip`. From the repository root, generate the SF1 data, start four workers and run [Q5](queries/tpch/q5.sql).

```sh
./scripts/test-tpch.sh
docker compose up --build -d --scale worker=4
docker compose exec -T coordinator coordinator -status -wait-workers 4 -timeout 45s
docker compose exec -T coordinator coordinator -query - < queries/tpch/q5.sql
```

The query prints CSV. Try another file from [queries/tpch](queries/tpch), then run `docker compose down` to stop the cluster.

<details>
<summary>Use your own data or run without Docker</summary>

For existing data, skip the generation step and export `QUERYFLEET_DATA` before starting Compose. Point it at a directory with one subdirectory per table and matching Parquet schemas within each table.

Compose exposes the coordinator at `127.0.0.1:50051`. Set `QUERYFLEET_PORT` to change the host port. Use a trusted network because gRPC has no authentication or encryption.

To run locally with the sample data, build with `go build -o bin/ ./cmd/...`. Start `bin/coordinator` and `bin/worker` in separate terminals. Use a third terminal to submit a query.

```sh
bin/coordinator -status -wait-workers 1 -timeout 10s
bin/coordinator -query 'SELECT n_name FROM nation ORDER BY n_name LIMIT 3'
```

Both servers accept `-data` and `-listen`. Give each extra worker a distinct port, for example `bin/worker -listen 127.0.0.1:50053`.

</details>

## Architecture

1. **Plan.** The [coordinator](internal/cluster/coordinator.go) builds a physical plan and splits it into [stages](internal/stages/plan.go) at shuffle boundaries. The [scheduler](internal/scheduler/scheduler.go) assigns one task per partition.
2. **Scan.** Workers read disjoint Parquet row groups. The [scanner](internal/storage/scan.go) reads only the required columns and skips row groups whose statistics rule out a match.
3. **Shuffle.** Workers broadcast small tables, partition large joins by key and compute partial aggregates locally. They write [Arrow IPC files](internal/shuffle) to disk for other workers to fetch over gRPC.
4. **Return results.** Workers merge partial aggregates. One worker applies any global sort and limit, then streams the results through the coordinator.

If a worker dies, the coordinator [retries unfinished tasks and rebuilds lost shuffle partitions](internal/cluster/recovery.go) on surviving workers. Recovery requires a live coordinator, at least one worker and unchanged input files.

**Scope.** QueryFleet supports a subset of `SELECT` with inner equijoins, filters, expressions, grouping, aggregates, sorting and limits. Subqueries, outer joins and window functions are unsupported. Hash tables, aggregate state and the final sort must fit in worker memory. See [DESIGN.md](DESIGN.md) for implementation choices and tradeoffs.

## SF10 benchmarks

QueryFleet and Spark SQL 3.5.6 ran the same queries over the same 64 Parquet files on one Apple M5 Pro with 48 GiB of RAM. Times are **medians in seconds** across three runs after one warmup. The total sums the unrounded medians.

| Query | 1 worker | 2 workers | 4 workers | 8 workers | Spark local[8] | 1→8 speedup |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Q1 | 20.967 | 10.816 | 5.798 | 3.359 | 5.012 | 6.24× |
| Q3 | 7.007 | 5.868 | 3.272 | 2.092 | 1.638 | 3.35× |
| Q5 | 7.908 | 9.784 | 4.603 | 3.112 | 3.469 | 2.54× |
| Q6 | 5.414 | 2.779 | 1.417 | 0.869 | 0.234 | 6.23× |
| Q10 | 6.985 | 5.847 | 3.153 | 2.118 | 1.293 | 3.30× |
| Q12 | 10.375 | 6.715 | 3.462 | 2.035 | 0.855 | 5.10× |
| Q14 | 4.883 | 2.947 | 1.403 | 0.857 | 0.346 | 5.70× |
| Total | 63.538 | 44.756 | 23.108 | 14.442 | 12.847 | 4.40× |

With eight workers, QueryFleet finished ahead of Spark on Q1 and Q5. Spark had the lower total runtime.

<details>
<summary>Scaling curves, measurement details and raw results</summary>

![Speedup relative to one worker for each query and the total](results/sf10/scaling.svg)

QueryFleet ran native worker processes with `GOMAXPROCS=1` per process. Spark used eight local threads. Timing covered SQL submission through the last result row. The script checked every result against DuckDB outside the timer.

The [QueryFleet log](results/sf10/queryfleet.log) shows membership timeouts with 1, 2 and 4 workers. Workers registered again and all tasks succeeded on their first attempt.

[QueryFleet timings](results/sf10/queryfleet.csv) · [Spark timings](results/sf10/spark.csv) · [Host and inputs](results/sf10/run.json) · [Spark settings](results/sf10/spark.json)

</details>

To reproduce the comparison, install JDK 11 alongside the [quick start](#quick-start) prerequisites and run `./scripts/benchmark.py`. The script sets up DuckDB and PySpark, generates or reuses the SF10 data and saves each run under `data/benchmark-sf10-*`.

## Tests

```sh
go test ./...                      # Fast tests with temporary fixtures
./scripts/test-tpch.sh             # Compare all seven SF1 queries with DuckDB
./scripts/test-tpch.sh --cluster   # Repeat on a temporary Compose cluster
./scripts/test-tpch.sh --recovery  # Check task retries and shuffle recovery
./scripts/test-tpch.sh --chaos     # Kill a worker in 100 trials per query
```

DuckDB generates test data and reference results. QueryFleet executes the SQL independently. The [integration tests](tests/integration/tpch_test.go) check column names, row counts, order, nulls and values.

<details>
<summary>Randomized worker failures</summary>

The [chaos test](tests/integration/chaos_test.go) starts eight local workers per trial, submits the query once and sends `SIGKILL` to a random busy worker after a random delay. A survivor must complete the affected partition and the original request must return the expected rows.

The [recorded run](results/chaos-sf1.csv) interrupted 688 running tasks and removed 12 freshly completed shuffle outputs. For a shorter check, run `QUERYFLEET_CHAOS_RUNS=2 ./scripts/test-tpch.sh --chaos`.

</details>
