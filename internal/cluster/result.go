package cluster

import (
	"bytes"
	"crypto/sha256"
	"hash"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "queryfleet/internal/rpcpb"
)

// Only the result partition writes to the client. Keep a digest of the IPC
// prefix already sent so a retry can resume at any byte, even inside a batch.
type resultStream struct {
	send   func(*pb.ResultChunk) error
	sent   int64
	digest hash.Hash
}

type resultAttempt struct {
	stream *resultStream
	skip   int64
	replay hash.Hash
}

func (s *resultStream) begin() *resultAttempt {
	return &resultAttempt{stream: s, skip: s.sent, replay: sha256.New()}
}

func (a *resultAttempt) write(data []byte) error {
	s := a.stream
	if a.skip > 0 {
		n := min(a.skip, int64(len(data)))
		a.replay.Write(data[:n])
		a.skip -= n
		data = data[n:]
		if a.skip == 0 && !bytes.Equal(a.replay.Sum(nil), s.digest.Sum(nil)) {
			return status.Error(codes.DataLoss, "result retry changed previously sent bytes")
		}
	}
	if len(data) == 0 {
		return nil
	}
	if err := s.send(&pb.ResultChunk{Data: data}); err != nil {
		return status.Errorf(codes.Aborted, "sending query result: %v", err)
	}
	s.digest.Write(data)
	s.sent += int64(len(data))
	return nil
}
