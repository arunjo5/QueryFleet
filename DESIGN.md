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
