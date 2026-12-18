package integration_test

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/big"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"

	"queryfleet/internal/cluster"
	"queryfleet/internal/execution"
	"queryfleet/internal/operator"
	pb "queryfleet/internal/rpcpb"
)

// DuckDB runs in a separate Python process before this test. QueryFleet only
// receives SQL and Parquet paths. The answers stay on the assertion side.
type answer struct {
	SQL     string
	Columns []string
	Rows    [][]*string
}

var tpchQueries = []string{"q1", "q3", "q5", "q6", "q10", "q12", "q14"}

func sf1Answers(t *testing.T, root string) map[string]answer {
	t.Helper()
	return readAnswers(t, filepath.Join(root, "tpch-answers.json"))
}

func readAnswers(t *testing.T, path string) map[string]answer {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var answers map[string]answer
	if err := json.Unmarshal(data, &answers); err != nil {
		t.Fatal(err)
	}
	for _, name := range tpchQueries {
		sql, err := os.ReadFile(filepath.Join("..", "..", "queries", "tpch", name+".sql"))
		if err != nil {
			t.Fatal(err)
		}
		if want, ok := answers[name]; !ok || want.SQL != string(sql) || len(want.Rows) == 0 {
			t.Fatalf("%s: missing or stale oracle output in %s", name, path)
		}
	}
	return answers
}

func TestTPCHSF1(t *testing.T) {
	root := os.Getenv("QUERYFLEET_SF1")
	if root == "" {
		t.Skip("run ./scripts/test-tpch.sh to generate and verify SF1")
	}
	answers := sf1Answers(t, root)
	tables := execution.Tables{}
	for _, name := range []string{"region", "nation", "supplier", "customer", "orders", "lineitem", "part", "partsupp"} {
		tables[name] = filepath.Join(root, "tpch-sf1", name)
	}
	var client pb.CoordinatorClient
	if addr := os.Getenv("QUERYFLEET_ADDR"); addr != "" {
		conn, err := cluster.Dial(addr)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		client = pb.NewCoordinatorClient(conn)
	}
	for _, name := range tpchQueries {
		want := answers[name]
		t.Run("local/"+name, func(t *testing.T) {
			op, err := tables.Query(t.Context(), want.SQL)
			if err != nil {
				t.Fatal(err)
			}
			checkResults(t, op, want)
		})
		if worker := os.Getenv("QUERYFLEET_RECOVERY_WORKER"); worker != "" {
			t.Run("recovery/"+name, func(t *testing.T) {
				checkRecovery(t, worker, filepath.Join(root, "tpch-sf1"), name, want)
			})
		}
		if client == nil {
			continue
		}
		t.Run("remote/"+name, func(t *testing.T) {
			before := status(t, client)
			if expected := os.Getenv("QUERYFLEET_WORKERS"); expected != "" && expected != strconv.Itoa(len(before.Workers)) {
				t.Fatalf("got %d workers, expected %s", len(before.Workers), expected)
			}
			op, err := cluster.Query(t.Context(), client, want.SQL)
			if err != nil {
				t.Fatal(err)
			}
			checkResults(t, op, want)
			checkDispatch(t, name, before, status(t, client))
		})
	}
}

func status(t *testing.T, c pb.CoordinatorClient) *pb.ClusterStatus {
	t.Helper()
	s, err := c.Status(t.Context(), &pb.Empty{})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func checkDispatch(t *testing.T, name string, before, after *pb.ClusterStatus) {
	t.Helper()
	width := len(before.Workers)
	previous := map[string]bool{}
	for _, task := range before.Tasks {
		previous[task.Id] = true
	}
	// Status keeps a rolling history. Require overlap to rule out missing
	// attempts when the same cluster runs many consecutive samples.
	if len(previous) > 0 && (len(after.Tasks) == 0 || !previous[after.Tasks[0].Id]) {
		t.Fatal("query exceeded the task history window")
	}
	workers := map[string]bool{}
	partitions := map[uint32]map[uint32]bool{}
	sizes := map[uint32]int{}
	exchanges := map[pb.Exchange]int{}
	var queryID string
	var remoteRows int64
	for _, task := range after.Tasks {
		if previous[task.Id] {
			continue
		}
		if queryID == "" {
			queryID = task.QueryId
		}
		if task.QueryId == "" || task.QueryId != queryID || task.StageId == 0 || task.Attempt != 1 || task.State != "succeeded" || task.WorkerId == "" || task.Report == nil {
			t.Fatalf("invalid task in isolated query: %v", task)
		}
		stage := partitions[task.StageId]
		if stage == nil {
			stage = map[uint32]bool{}
			partitions[task.StageId] = stage
			sizes[task.StageId] = width
			if task.Exchange == pb.Exchange_BROADCAST || task.Exchange == pb.Exchange_RETURN {
				sizes[task.StageId] = 1
			}
		}
		if stage[task.Partition] || int(task.Partition) >= sizes[task.StageId] {
			t.Fatalf("invalid partition: %v", task)
		}
		stage[task.Partition] = true
		workers[task.WorkerId] = true
		exchanges[task.Exchange]++
		remoteRows += task.Report.RemoteRows
		if task.Exchange != pb.Exchange_RETURN && task.Report.ShuffleBytes <= 0 {
			t.Fatalf("missing shuffle output: %v", task)
		}
	}
	if len(workers) != width || len(after.Workers) != width || exchanges[pb.Exchange_RETURN] != 1 {
		t.Fatalf("expected %d workers and one result: workers=%v exchanges=%v", width, workers, exchanges)
	}
	if width > 1 {
		if remoteRows == 0 || exchanges[pb.Exchange_GATHER] != width || name != "q6" && exchanges[pb.Exchange_HASH] < width {
			t.Fatalf("missing distributed work: %v, remote rows=%d", exchanges, remoteRows)
		}
		if (name == "q5" || name == "q10") && exchanges[pb.Exchange_BROADCAST] == 0 {
			t.Fatal("missing dimension broadcast")
		}
		for id, parts := range partitions {
			if len(parts) != sizes[id] {
				t.Fatalf("incomplete stage %d: %v", id, parts)
			}
		}
	}
	t.Logf("workers=%d, stages=%d, rows from peers=%d", len(workers), len(partitions), remoteRows)
}

func checkColumns(t *testing.T, schema *arrow.Schema, want answer) {
	t.Helper()
	if schema.NumFields() != len(want.Columns) {
		t.Fatalf("unexpected schema %s", schema)
	}
	for i, name := range want.Columns {
		if got := schema.Field(i).Name; got != name {
			t.Fatalf("column %d = %s, want %s", i, got, name)
		}
	}
}

func checkResults(t *testing.T, op operator.Operator, want answer) {
	t.Helper()
	defer func() {
		if err := op.Close(); err != nil {
			t.Error(err)
		}
	}()
	checkColumns(t, op.Schema(), want)
	// Every multirow fixture specifies ORDER BY. Compare the stream in
	// order so a broken sort or limit cannot pass as a matching set.
	n := 0
	for {
		b, err := op.Next(t.Context())
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		err = compareBatch(b, n, want)
		n += int(b.NumRows())
		b.Release()
		if err != nil {
			t.Fatal(err)
		}
	}
	if n != len(want.Rows) {
		t.Fatalf("got %d rows, want %d", n, len(want.Rows))
	}
	t.Logf("matched DuckDB (rows=%d, columns=%d)", n, len(want.Columns))
}

func compareBatch(b arrow.RecordBatch, offset int, want answer) error {
	for i := range int(b.NumRows()) {
		if offset+i >= len(want.Rows) {
			return fmt.Errorf("extra row at position %d", offset+i+1)
		}
		expected := want.Rows[offset+i]
		if len(expected) != int(b.NumCols()) {
			return fmt.Errorf("wrong column count for row %d", offset+i+1)
		}
		for j, col := range b.Columns() {
			cell := expected[j]
			if cell == nil && col.IsNull(i) {
				continue
			}
			if cell == nil || col.IsNull(i) {
				return fmt.Errorf("row %d %s: null mismatch", offset+i+1, b.ColumnName(j))
			}
			if !equalValue(col, i, *cell) {
				return fmt.Errorf("row %d %s: got %q, DuckDB returned %q", offset+i+1, b.ColumnName(j), col.ValueStr(i), *cell)
			}
		}
	}
	return nil
}

func equalValue(col arrow.Array, i int, want string) bool {
	switch a := col.(type) {
	case *array.Decimal128:
		// Preserve every digit, allowing only different trailing zeroes.
		scale := a.DataType().(*arrow.Decimal128Type).Scale
		got := a.Value(i).ToString(scale)
		x, ok := new(big.Rat).SetString(got)
		y, valid := new(big.Rat).SetString(want)
		return ok && valid && x.Cmp(y) == 0
	case *array.Float64:
		// Python emits round-trip float strings. Require identical binary64 bits.
		v, err := strconv.ParseFloat(want, 64)
		return err == nil && math.Float64bits(a.Value(i)) == math.Float64bits(v)
	default:
		return col.ValueStr(i) == want
	}
}
