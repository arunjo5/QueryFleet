package cluster

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"

	"google.golang.org/grpc"

	"queryfleet/internal/execution"
)

// SQL names resolve only to immediate subdirectories of the configured root.
func Tables(root string) (execution.Tables, error) {
	entries, err := os.ReadDir(root)
	if err != nil {
		return nil, err
	}
	tables := execution.Tables{}
	for _, e := range entries {
		if e.IsDir() {
			tables[e.Name()] = filepath.Join(root, e.Name())
		}
	}
	if len(tables) == 0 {
		return nil, fmt.Errorf("no table directories under %q", root)
	}
	return tables, nil
}

func Serve(ctx context.Context, s *grpc.Server, listener net.Listener) error {
	stop := context.AfterFunc(ctx, s.Stop)
	defer stop()
	return s.Serve(listener)
}
