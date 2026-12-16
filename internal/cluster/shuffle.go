package cluster

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/apache/arrow-go/v18/arrow"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"queryfleet/internal/operator"
	pb "queryfleet/internal/rpcpb"
	"queryfleet/internal/shuffle"
	"queryfleet/internal/stream"
)

func (w *Worker) Fetch(block *pb.Block, out grpc.ServerStreamingServer[pb.ResultChunk]) error {
	if w.Shuffle == nil {
		return status.Error(codes.FailedPrecondition, "worker has no shuffle storage")
	}
	id := shuffle.Output{Query: block.QueryId, Stage: block.StageId, Partition: block.Partition, Attempt: block.Attempt}
	file, err := w.Shuffle.Open(id, block.Bucket)
	if errors.Is(err, os.ErrNotExist) {
		return status.Error(codes.NotFound, "shuffle block not found")
	}
	if err != nil {
		return rpcError(out.Context(), codes.InvalidArgument, err)
	}
	defer file.Close()
	err = stream.Copy(out.Context(), file, func(data []byte) error { return out.Send(&pb.ResultChunk{Data: data}) })
	if err != nil {
		return rpcError(out.Context(), codes.Internal, err)
	}
	return nil
}

func (w *Worker) Drop(ctx context.Context, query *pb.QueryID) (*pb.Ack, error) {
	if set, ok := w.readers.LoadAndDelete(query.Id); ok {
		for _, conn := range set.(*peers).drain() {
			conn.Close()
		}
	}
	if w.Shuffle != nil {
		if err := w.Shuffle.Drop(query.Id); err != nil {
			return nil, rpcError(ctx, codes.Internal, err)
		}
	}
	return &pb.Ack{}, nil
}

// Read one producer at a time, in partition order. Empty buckets also carry
// a schema, so a join can be bound before either side has produced a row.
type shuffleInput struct {
	ctx     context.Context
	schema  *arrow.Schema
	sources []*pb.Location
	current operator.Operator
	report  *pb.TaskReport
	peers   *peers
}

func openInput(ctx context.Context, req *pb.TaskRequest, input *pb.Input, report *pb.TaskReport, peers *peers) (operator.Operator, error) {
	upstream := input.Upstream
	s := &shuffleInput{ctx: ctx, report: report, peers: peers}
	for _, loc := range req.Inputs {
		if loc.GetBlock().GetStageId() != upstream {
			continue
		}
		if loc.Block.Attempt == 0 || loc.Block.QueryId != req.QueryId || int(loc.Block.Partition) != len(s.sources) {
			return nil, fmt.Errorf("invalid input for stage %d", upstream)
		}
		s.sources = append(s.sources, loc)
	}
	if len(s.sources) != int(input.Producers) || len(s.sources) == 0 {
		return nil, fmt.Errorf("stage %d: got %d inputs, expected %d", upstream, len(s.sources), input.Producers)
	}
	if err := s.open(); err != nil {
		return nil, err
	}
	return s, nil
}

// Preserve the failed producer across the consumer's Execute RPC. Treating
// a Fetch disconnect as an Execute disconnect would evict a healthy reader.
func fetchError(ctx context.Context, block *pb.Block, err error) error {
	if err == nil || ctx.Err() != nil {
		return err
	}
	code := status.Code(err)
	switch {
	case errors.Is(err, io.ErrUnexpectedEOF):
		code = codes.NotFound
	case code == codes.Canceled:
		code = codes.Unavailable
	case code != codes.NotFound && code != codes.Unavailable:
		return err
	}
	st, detailErr := status.New(code, err.Error()).WithDetails(block)
	if detailErr != nil {
		return status.Error(codes.Internal, detailErr.Error())
	}
	return st.Err()
}

func (s *shuffleInput) open() (err error) {
	loc := s.sources[0]
	defer func() { err = fetchError(s.ctx, loc.Block, err) }()
	conn, err := s.peers.connect(loc.Address)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(s.ctx)
	in, err := pb.NewWorkerClient(conn).Fetch(ctx, loc.Block)
	if err != nil {
		cancel()
		return err
	}
	op, err := readIPC(ctx, in, cancel)
	if err != nil {
		return err
	}
	if s.schema != nil && !s.schema.Equal(op.Schema()) {
		op.Close()
		return errors.New("shuffle input schemas differ")
	}
	s.schema, s.current = op.Schema(), op
	return nil
}

func (s *shuffleInput) Schema() *arrow.Schema { return s.schema }

func (s *shuffleInput) Next(ctx context.Context) (arrow.RecordBatch, error) {
	for len(s.sources) > 0 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if s.current == nil {
			if err := s.open(); err != nil {
				return nil, err
			}
		}
		b, err := s.current.Next(ctx)
		if err == io.EOF {
			s.current.Close()
			s.current = nil
			s.sources = s.sources[1:]
			continue
		}
		if err != nil {
			return nil, fetchError(s.ctx, s.sources[0].Block, err)
		}
		if s.sources[0].Remote {
			s.report.RemoteRows += b.NumRows()
		}
		return b, nil
	}
	return nil, io.EOF
}

func (s *shuffleInput) Close() error {
	s.sources = nil
	if s.current == nil {
		return nil
	}
	op := s.current
	s.current = nil
	return op.Close()
}
