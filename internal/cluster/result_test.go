package cluster

import (
	"bytes"
	"crypto/sha256"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "queryfleet/internal/rpcpb"
)

func TestReplayPrefix(t *testing.T) {
	var got bytes.Buffer
	results := resultStream{digest: sha256.New(), send: func(chunk *pb.ResultChunk) error {
		_, err := got.Write(chunk.Data)
		return err
	}}
	for _, chunks := range [][]string{{"abc", "def"}, {"ab"}, {"a", "bcdefgh"}, {"abcdef", "gh", "ij"}} {
		attempt := results.begin()
		for _, chunk := range chunks {
			if err := attempt.write([]byte(chunk)); err != nil {
				t.Fatal(err)
			}
		}
	}
	if got.String() != "abcdefghij" {
		t.Fatal(got.String())
	}
	if err := results.begin().write([]byte("abcdefghiX-trailing")); status.Code(err) != codes.DataLoss || got.String() != "abcdefghij" {
		t.Fatalf("accepted a changed prefix: %q, %v", got.String(), err)
	}
}
