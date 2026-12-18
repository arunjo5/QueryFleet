# QueryFleet design decisions

## Stage 1 — Storage and execution primitives

### Pull one Arrow batch at a time

Each operator exposes `Schema`, `Next(ctx)` and `Close`. A single consumer pulls only as much data as it wants. A future limit operator can stop reading by closing its input. A channel per operator would introduce goroutines, queue sizing and shutdown coordination before we have independent work to overlap. Materializing the whole table would tie memory use to table size.

The default request is 4,096 rows. This configurable starting point bounds rows per batch. Variable-width columns and Parquet page buffers still affect the number of bytes in memory. We can tune it once we have benchmark data.

### Make ownership explicit

The Parquet reader owns its current batch and may release it on the next read. The source retains one reference for the caller. Each transform releases its input after producing an owned output. Constructors take ownership of the upstream operator only on success. Closing the outer operator closes the chain exactly once. Callers must release batches they keep, even after closing the stream.

Borrowing until the next call would make it easy for a later join to hold invalid buffers. Copying every batch would waste bandwidth. Tests use Arrow's checked allocator for batch and compute buffers. The Parquet reader manages its own internal buffer pool.

### Bind names once and visit files in a stable order

Open snapshots the directory listing, binds the first file's flat schema and checks subsequent schemas as it opens each file. Only one file stays open. Eagerly opening every file would catch schema differences earlier but would consume one descriptor per file. Callers must treat a late read error as a failed scan.

TPC-H tables are flat, so a top-level field maps to one Parquet leaf. Nested schemas are rejected explicitly. Supporting them would require mapping field paths to sets of leaves and reconstructing nested values. File order makes scans reproducible. SQL result ordering will still require an explicit sort.

### Separate physical and output columns

The physical read set is the union of requested columns and the filter key. Each column is decoded once per selected group. The final projection retains existing Arrow arrays, reorders them, permits repeated output columns and removes any hidden filter key. Reading all columns and projecting afterward would waste I/O. Reading only output columns would lose the input needed for a filter on a hidden column.

### Prove when a row group can be skipped

A range filter can discard a group if every value is null or its recorded bounds are disjoint from the requested interval. Groups with missing or unusable statistics stay in the scan. Every decoded batch still passes through the exact predicate because overlapping bounds cannot identify individual matches.

Stage 1 uses signed integer comparisons, including Date32 values encoded as days since 1970-01-01. Converting all bounds to floating point could merge adjacent integer keys above 2⁵³. Unsupported filter types fail during binding. The wider expression language belongs to Stage 2.

[The pushdown test](internal/storage/pushdown_test.go) damages pages in a temporary file while preserving its footer. It requires a scan excluding those pages to succeed and separate control scans reading them to fail. Checking result rows alone could miss an implementation that decodes every page.

### Select rows once per batch

A predicate returns a nullable Boolean array. QueryFleet builds one ordered list of positions where the mask is valid and true. Empty selections advance to the next batch. All-true selections reuse the input. For mixed batches, Arrow's `TakeArray` gathers the selected positions from each column, including nulls, decimals and variable-width strings. Reimplementing each physical encoding would duplicate Arrow's buffer handling. Converting to Go row objects would lose the columnar layout.

### Keep the first dependency and test surface small

The module uses the local name `queryfleet` until a repository URL is chosen. The sole direct dependency is Apache Arrow Go v18.9.0. Its Parquet adapter imports Arrow Flight, which brings in gRPC and protobuf transitively. Stage 1 does not run an RPC service. Go tests generate temporary fixtures instead of committing binary data or requiring a separate database installation. The SF1 comparison needs the complete single-node SQL engine in Stage 3.

## Stage 2 — SQL parsing, expressions and planning

### Isolate PostgreSQL syntax

The approved parser dependency is `pg_query_go` v6.2.5. It requires cgo and a C compiler. It supplies a PostgreSQL parse tree, including operator precedence, quoted identifiers and interval syntax. A handwritten grammar would duplicate that work. Only `internal/parser` imports the parser. It translates one SELECT into [QueryFleet's syntax tree](internal/sqlast/ast.go) and rejects unsupported clauses explicitly. Passing generated parser nodes into every operator would couple execution to PostgreSQL's grammar.

### Resolve names before choosing operators

The logical plan binds columns to the table names or aliases in scope. Each JOIN ON sees only the tables in its two subtrees. Flattening conditions earlier would make later tables visible and could turn a valid unqualified reference into an ambiguous one. Once bound, inner join conditions and WHERE predicates can be analyzed together. Outer joins would require different null-preservation rules.

The binder checks grouped columns and prevents nested aggregates. It substitutes temporary typed slots for aggregate results when checking surrounding scalar arithmetic. This lets Q14 type-check a ratio of sums without teaching the scalar evaluator to aggregate rows. ORDER BY resolves output names and ordinals to their original expressions before sorting, which also allows a hidden sort key.

### Choose a deterministic join order

The physical plan starts with the first FROM table. Each next hash join adds the first remaining table connected by an equality key, retaining every connecting key. Q5 requires both supplier identity and nation equality. Joining on just one key changes the result. Disconnected tables produce an error instead of an accidental Cartesian product. A cost-based search would need cardinality estimates we have yet to collect.

### Separate scan hints from SQL truth

The planner splits top-level AND terms and pushes single-table predicates down. A disjunction stays intact, since pushing only one arm can discard matches from the other. Predicates involving several tables stay above the joins unless they supply equality keys.

Scans request every column needed by the plan in file order. Literal-only projections and COUNT(*) request one column to preserve row counts. The first eligible integer or Date32 column supplies a pruning range. The planner folds constants, intersects bounds and translates strict inequalities to inclusive endpoints with overflow checks. Contradictory or unsafe bounds fall back to exact filtering.

Storage's `Prune` hint skips entire groups. The SQL filter evaluates the full condition once on decoded batches. Using the Stage 1 `Filter` option here would also gather rows for the range separately. Direct storage callers retain that exact range filter.

### Evaluate typed expressions on Arrow batches

Binding resolves column positions and result types before execution. Computed expressions iterate over the input arrays and append to a single Arrow builder per output expression. A direct column reference retains its input array. Building intermediate arrays for every syntax node would allocate extra buffers and could evaluate an unused CASE branch. The current evaluator visits only the chosen branch and implements three-valued AND, OR and IN.

Integer arithmetic checks overflow. Decimal128 addition and subtraction align scales, and multiplication adds scales. Converting prices to floats at scan time would lose decimal precision. Division uses Float64 and reports division by zero. Month and year arithmetic clamp to the last valid day, so adding a month to January 31 in a leap year produces February 29.

### Keep planning independent of execution

The catalog maps table names to Arrow schemas. The file-backed entry point reads the first footer of each referenced directory, and only registered names can reach the filesystem. Deriving file paths directly from SQL would expose unrelated paths. Reopening the first file for execution costs a second footer read but keeps planning free of live readers.

The physical plan can describe joins, aggregation, sorting and limits now. Executing such a plan returns `ErrNotExecutable` before scanning rows. Dropping an unavailable operator would produce plausible but incorrect results. The seven SQL fixtures test plan structure only. Stage 3 adds these operators and compares actual results with DuckDB at scale factor 1.

## Stage 3 — Single-node execution

### Bind physical columns once

Each scan first evaluates its table predicates using the names from Parquet. A zero-copy projection then qualifies the field names with the table alias. Quoting the two components separately distinguishes identifiers containing periods. Resolving by bare name after a join would confuse two columns named `id`, particularly in self-joins.

The [execution pipeline](internal/execution/pipeline.go) gives each aggregate a result slot. It rewrites aggregate references inside expressions and sort keys to those slots, leaving the plan intact. For example, Q14 computes two sums and then divides their results. Calculating a percentage on each row before grouping would produce a different answer. The binder and accumulator share one function for aggregate result types.

### Build one hash table and stream the probe input

The planner reads Parquet footer row counts and selects the smaller estimated side for each hash table. After a join it uses the larger input count as a rough estimate for the next decision. This is useful for key-to-foreign-key joins. Filters and duplicate keys can make the estimate inaccurate. Always building the right side would retain the entire lineitem input for several of the seven queries.

The join keeps Arrow batches on the build side. A hash table maps each encoded key to a chain of row references, preserving all duplicate matches without copying payloads into Go row objects. The probe side resumes a duplicate chain across output batches of up to 4,096 rows. Switching the build side preserves logical column order. Predicates spanning tables that are not equality keys run after the joins.

### Share one key encoding

[Key encoding](internal/row/row.go) includes a validity marker per field, length-prefixed strings and fixed-width numeric values. Delimiter-separated strings could collide when a value contains the delimiter. The map compares complete keys, so equal hash values alone cannot produce matches. Integer widths share an encoding, decimal join keys require equal scales, and floating-point keys normalize signed zeros and NaN payloads. Inner joins skip keys containing nulls. Grouping retains them so matching null keys form one group.

### Maintain aggregate state per group

A hash map assigns each new group a numeric index in encounter order. Aggregate state and output builders use chunks of 4,096 groups. This avoids storing every row of a group or depending on Go map iteration order. COUNT(*) counts every row and the other forms ignore null inputs. A global aggregate over empty input emits one row with a zero count and null values. An empty grouped query emits no rows.

Integer and decimal sums accumulate in checked Decimal128 values. AVG divides the unscaled total by the count and scale factor at finalization. MIN and MAX retain the winning Arrow arrays until replaced or emitted. This keeps variable-width values valid after the input batch is released, at the cost of potentially retaining a full array for one winning value.

### Sort row positions and stop pulling at LIMIT

The stable in-memory sort evaluates each key once per batch. It sorts row positions, preserving tied input order and putting nulls last in both directions. Moving entire rows on each comparison would copy variable-width values repeatedly. Sorting precedes projection so an ORDER BY key can be hidden from the final output. LIMIT returns a shared slice for a partial batch and avoids starting upstream work for LIMIT 0.

Join build data, group state and sort inputs must fit in memory. This implementation favors a single general sort over a specialized top-K heap. It does not spill to disk.

### Verify against a separate engine

The [test script](scripts/test-tpch.sh) installs the approved DuckDB dependency in a Python virtual environment. A fresh DuckDB connection reads the exported Parquet files to compute the expected results. Comparing against the original dbgen tables would leave differences in export and file selection untested. Running the oracle out of process keeps DuckDB outside the Go module.

The Go test checks the exact SQL text associated with each reference result, column names, row order, count and values. Integer keys, strings and dates compare directly. Decimal text is parsed as an exact rational so trailing zeros do not affect equality. Floats must have identical binary64 bits. This stricter check exposed a one-bit Q14 discrepancy caused by multiplying by a rounded reciprocal during decimal conversion. Dividing the unscaled integer by a power of ten directly fixes the discrepancy without a tolerance.

## Stage 4 — Coordinator and workers

### Send a bound plan to the worker

The coordinator reads Parquet footers from the shared directory, binds SQL and picks join build sides. Sending SQL to workers would repeat planning and let workers choose different physical plans. The [protobuf contract](proto/queryfleet.proto) carries table names and operators. Each worker resolves names against its own data directory, so host paths stay local.

[Plan encoding](internal/planwire/codec.go) gives each expression an ID after encoding its children. SELECT and ORDER BY can point to the same aggregate slot. Copying each expression tree independently would break that identity. Backward references also let the decoder reject cycles in one pass. An Arrow IPC schema preserves decimal precision and scale without duplicating Arrow's type system in protobuf.

### Schedule one partition per query

A task currently covers the entire physical plan as partition zero. Splitting input files before implementing exchange operators would produce incomplete joins and separate totals for the same group. Independent queries can already use separate workers.

The scheduler assigns one task per worker at a time to bound concurrent in-memory joins and sorts. It rotates through idle workers and admits waiting tasks in submission order. With no live workers it returns an error. Falling back to local execution could hide a broken cluster. Status keeps active tasks and the latest 128 terminal records to bound history size.

### Discover workers through registration

A worker advertises its listening port. The coordinator gets its IP from the gRPC peer, so a task goes to the selected replica even when several replicas share a Compose service name. This requires direct connectivity between peers. Only the coordinator port is published on host loopback. Plaintext gRPC keeps local setup simple and requires a trusted network.

Heartbeats run independently of query execution every two seconds. A ten-second lease tolerates missed heartbeats and expires without a clean shutdown. Workers register again after losing membership. Stage 6 extends lease expiry to interrupt active tasks and recover their output.

### Relay Arrow IPC with backpressure

The worker writes one IPC stream per task, including the schema for an empty result. Chunks are limited to 256 KiB so wide batches can cross the RPC message limit without raising it. The coordinator forwards one chunk at a time. Decoding and rebuilding batches there would add copying and memory pressure. The client checks both the IPC end marker and the final RPC status to catch truncation and late worker errors.

The coordinator binary also runs as a query and status client. This exercises the same RPCs from a terminal or container health check without a third binary. Both binaries share a single container image, with the C compiler and Go toolchain confined to the build layer.

### Regenerate the RPC bindings

The generated Go files live in `internal/rpcpb` so ordinary builds need no protobuf tools. After editing the contract, run this from the repository root with protoc 33.5, protoc-gen-go v1.36.12 and protoc-gen-go-grpc v1.6.2 on PATH.

```sh
protoc --go_out=. --go_opt=module=queryfleet \
  --go-grpc_out=. --go-grpc_opt=module=queryfleet proto/queryfleet.proto
```

## Stage 5 — Distributed execution and shuffle

### Partition row groups before pruning

The coordinator checks that all file schemas match and includes the number of row groups per file in the bound plan. Individual tasks may never open the same files, so a worker alone cannot catch every mismatch. Each scan task owns a contiguous slice of the row groups in filename order. Partitioning by file alone would leave workers idle when a table has fewer files than workers. Splitting before applying footer predicates keeps ownership independent of which groups survive. An empty partition still reads a footer to provide a schema. Files must remain unchanged during the query.

### Cut the pipeline at exchanges

The [stage planner](internal/stages/plan.go) builds a producer-first list. Each stage names its scans, joins and incoming exchanges using indices into the bound plan. That keeps expression identity intact and avoids constructing a new SQL statement per task. The coordinator fixes the partition count from the number of live workers at planning time. One worker, a single row group without joins, or LIMIT 0 uses the direct execution path.

A task writes one Arrow IPC stream per destination bucket on its own disk. It hashes the same encoded key used by joins and GROUP BY with FNV-1a. A process-specific hash seed could send equal keys to different workers. Hash collisions are safe because the receiving operators still compare full keys. Empty buckets carry a schema. A directory rename publishes all of a task's buckets together after the files close.

The [dispatcher](internal/cluster/dispatch.go) waits for a stage to finish before starting its consumers. Pipelining could overlap stages, but would require handling incomplete inputs and coordinating producers with consumers that compete for the same worker slots. Consumers fetch one bucket from each producer in partition order regardless of task completion order. The same gRPC Fetch path handles local and remote buckets. The coordinator tracks locations and forwards only the final result.

### Broadcast small tables and repartition large joins

A hash exchange on both sides places equal composite keys together even if the two scans split the data differently. For a small base table, a single producer writes one copy and each join partition fetches it. This saves a shuffle of the other side. The initial cutoff is 16,384 rows from Parquet footers, chosen to cover the small SF1 dimension tables. Row counts ignore column width and filter selectivity. Broadcasting an intermediate join on that estimate could replicate a much larger result than expected.

### Merge aggregate state before projection

Each partition applies remaining filters and computes partial groups. Equal group keys hash to the same final task. MIN and MAX merge their winning values, COUNT adds counts, and SUM adds subtotals. AVG carries an unrounded subtotal and its non-null count. Averaging partition means would give a one-row partition the same weight as a thousand-row partition. Integer subtotals travel as Decimal128 with an Arrow field marker so a temporary overflow of the 64-bit result type does not reject a valid final sum.

One task gathers the reduced rows, sorts on the original keys, evaluates projections and applies LIMIT once. Applying LIMIT independently could change which rows survive. Without grouping keys, this task also merges the global aggregate. A distributed sort would reduce peak memory for large results but requires another partitioning strategy.

### Keep shuffle files local to a query

A random query ID separates concurrent tasks and coordinator restarts. Workers derive filenames from that ID and numeric stage, partition and bucket IDs. Each worker owns a private scratch directory. A shared filesystem for shuffle would hide network transfers and allow consumers to bypass the producing worker.

The coordinator sends Drop to producers after success, failure or cancellation with a separate cleanup deadline. A hard process crash may leave temporary files behind. Status records the number of bytes written and rows received from distinct workers so tests can distinguish actual exchange traffic from empty files and local reads.

## Stage 6 — Worker failure recovery

### Detect a dead worker even when an RPC stalls

Each worker process generates a random instance ID and includes it in registration and heartbeats. A [lease](internal/scheduler/lease.go) belongs to one registration. An old heartbeat or a late RPC error cannot renew or evict a replacement at the same address. Tracking the worker name alone would treat the replacement as the owner of files left on a different disk.

The coordinator watches the leases of the assigned worker and each direct input producer. A disconnect can invalidate a lease immediately. An expiry timer also cancels affected RPCs when a worker goes silent. Waiting for the next scheduling decision would leave a stalled query blocked if every slot were busy.

### Rebuild just the missing partitions

The [coordinator](internal/cluster/recovery.go) keeps the original plan and partition count for the life of the query. Shrinking the plan after a failure would change row group ranges and hash buckets. Each partition records its last successful owner and attempt. A retry has a fresh task ID and writes into a separate attempt directory. Consumers request the exact successful attempt, so a late write cannot replace their input.

Recovery starts from the requested output and follows dependencies only when a partition needs work. An intact intermediate file remains valid even if its inputs have disappeared. A failed Fetch carries the [block identity](proto/queryfleet.proto) in its gRPC status. A missing file invalidates that producer partition. A disconnected producer loses its lease. Blindly retrying the reader would keep requesting the same unavailable file.

All attempts in the current group release their slots before repairs begin. Otherwise readers could occupy every worker while waiting for a producer. This also lets multiple readers report one lost broadcast and share one rebuild. The coordinator asks every contacted producer to clean up all attempts when the query ends.

Each partition gets four attempts including the first. This bounds work on persistent failures while allowing a retry to discover another missing input. SQL errors, client cancellation and an empty cluster end the query. Recovery state lives in the coordinator's memory, so a coordinator crash ends its queries.

### Resume a partially delivered result

Restarting the last task can repeat rows that have reached the client. Buffering the entire result would make coordinator memory grow with the query output. Instead, the [result stream](internal/cluster/result.go) records the byte count and SHA-256 digest of the Arrow IPC prefix sent so far. A retry reproduces and verifies that prefix before forwarding new bytes. The check works across different RPC chunk boundaries. A changed or shortened prefix fails the query.

### Verify recovery with one client request

The [SF1 test](tests/integration/recovery_test.go) kills an actual worker process during a running partition. For join queries it picks a worker that already produced a shuffle file. The test checks attempt history against the lost partitions and compares the original request's result with DuckDB. A client-side retry could hide a failed query. Separate tests interrupt a fetch, remove nested inputs, expire a lease and disconnect the result worker after the first batch reaches the client.

## Stage 7 — Randomized worker failures

### Choose a live task at a random time

The [chaos test](tests/integration/chaos_test.go) starts a fresh coordinator and eight local worker processes per trial. Reusing a cluster would carry old task history, membership and shuffle files into the next trial. Running real worker binaries lets the OS terminate the process and its open streams. Injecting an RPC error alone would leave the worker able to serve other requests.

For each query, three runs without failures establish the time to the first result. All three must match DuckDB. The test draws a delay uniformly from zero to 80% of the shortest observed time. A fixed delay could miss a fast query or always hit the first scan of a slower one. The margin reduces missed kills when execution time varies.

After the delay, the test polls status until at least one task is running. Each worker has one execution slot, so sampling uniformly from running tasks gives each busy worker an equal chance. Sorting by worker ID removes status ordering from the draw. A seed controls the random sequence for each query. Scheduling and elapsed time still vary between runs.

### Require evidence of recovery

Each trial issues one SQL request. The test verifies SIGKILL through the child's exit status, checks the full result against DuckDB and requires seven surviving workers. A survivor must have finished a later attempt of the same query, stage and partition. If the task finished between the status response and the kill, the test still requires its output to have been recomputed. A missed kill, wrong answer or missing retry stops the run. The CSV retains the failed trial.

### Reuse gRPC connections within each query

The first sustained run stopped during Q3. Opening a TCP connection for every block left enough sockets in TIME_WAIT to exhaust the local port range. Even calls to healthy workers failed. Raising the OS limit or pausing between trials would leave the same problem in the engine.

The coordinator now shares one [gRPC connection](internal/cluster/peers.go) per worker for task dispatch and cleanup. Each worker shares one connection per producer for that query. Closing a fetch cancels only its stream. Drop releases the query's connections and files, including on workers that only read shuffle data. Per-query ownership keeps cancellation and cleanup independent across concurrent queries. If the coordinator dies before cleanup, a worker can retain query resources until it exits.

## Stage 8 — SF10 benchmarks

### Share one input and one host

The [generator](scripts/tpch.py) keeps SF1 and SF10 in separate directories. At SF10 it splits each table into eight files with disjoint row ID ranges. Both engines read the same files in place. Independent exports could change compression, row group boundaries and scan cost. The [runner](scripts/benchmark.py) records the SQL and Parquet checksums and the host and runtime versions. DuckDB reads the exported files to compute the expected rows before either timer starts.

Spark and QueryFleet run sequentially on the same host. Running the native processes avoids comparing Docker bind mounts with direct host reads. QueryFleet uses one Go execution slot per process so increasing the worker count also increases available Go parallelism. Leaving every process at its default could let even one worker use every logical CPU. Spark uses eight local task slots, eight shuffle partitions and adaptive execution. These settings leave both engines free to use additional threads for I/O and runtime services. No CPU affinity or equal memory limit is imposed.

### Time the complete client request

The [Go harness](tests/integration/benchmark_test.go) runs a real gRPC coordinator in the test process and starts worker binaries. It reuses one cluster per worker count. The [Spark runner](scripts/bench_spark.py) uses a single session with Parquet views registered before timing. Starting a JVM or cluster per sample would mix startup cost into every query.

Each timer starts before SQL submission and stops after the last row and successful completion. Spark collects the rows into Python. QueryFleet retains the small result batches until after the stream closes. Timing just the first batch could miss later work or a failed stream. QueryFleet reads Parquet footers during planning. Spark can reuse metadata from view registration. Neither harness caches query results or clears the OS file cache.

The runners verify column names, row order, row count, nulls and values outside the timer. QueryFleet reuses the SF1 comparison, including exact floating-point bits. For Q1 averages and the Q14 ratio, Spark returns a decimal with six fractional digits. Only those fields compare against DuckDB's double rounded to that scale. A general tolerance would also hide errors in exact monetary totals. QueryFleet status must show every worker, successful first attempts and peer traffic for distributed runs.

### Keep the samples behind the summary

Each configuration runs the fixtures in the same order. Each query gets one warmup and three measured executions. Both CSV files keep the warmup as sample zero so the [report](scripts/bench_report.py) can exclude it explicitly. The median limits the effect of an unusually slow run. Selecting the fastest sample would systematically favor lower times. Missing or repeated samples stop report generation.

Speedup is the one-worker median divided by the median at each worker count. The total uses sums of unrounded medians. Averaging per-query speedups would give short and long queries equal weight. A single worker uses the direct plan, so the first step to two workers includes the cost of introducing shuffle. The comparison covers one machine with shared memory bandwidth and storage. It cannot predict performance across multiple hosts.
