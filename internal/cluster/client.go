package cluster

import (
	"context"
	"net"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"queryfleet/internal/operator"
	pb "queryfleet/internal/rpcpb"
	"queryfleet/internal/stream"
)

func Dial(address string) (*grpc.ClientConn, error) {
	if _, _, err := net.SplitHostPort(address); err != nil {
		return nil, err
	}
	return grpc.NewClient("passthrough:///"+address, grpc.WithTransportCredentials(insecure.NewCredentials()))
}

func Query(ctx context.Context, c pb.CoordinatorClient, sql string) (operator.Operator, error) {
	ctx, cancel := context.WithCancel(ctx)
	in, err := c.Query(ctx, &pb.QueryRequest{Sql: sql})
	if err != nil {
		cancel()
		return nil, err
	}
	return readIPC(ctx, in, cancel)
}

func readIPC(ctx context.Context, in grpc.ServerStreamingClient[pb.ResultChunk], cancel context.CancelFunc) (operator.Operator, error) {
	return stream.Read(ctx, func() ([]byte, error) {
		chunk, err := in.Recv()
		if err != nil {
			return nil, err
		}
		return chunk.Data, nil
	}, cancel)
}
