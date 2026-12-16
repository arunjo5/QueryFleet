package cluster

import (
	"context"
	"sync"

	"google.golang.org/grpc"
)

// A query multiplexes RPCs to the same worker over one gRPC connection.
// Dialing once per shuffle block can exhaust local TCP ports before reuse.
type peers struct {
	mu     sync.Mutex
	conns  map[string]*grpc.ClientConn
	closed bool
}

func (p *peers) connect(address string) (*grpc.ClientConn, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil, context.Canceled
	}
	if conn := p.conns[address]; conn != nil {
		return conn, nil
	}
	conn, err := Dial(address)
	if err != nil {
		return nil, err
	}
	if p.conns == nil {
		p.conns = make(map[string]*grpc.ClientConn)
	}
	p.conns[address] = conn
	return conn, nil
}

// Hand the connections to cleanup. A canceled task may still be unwinding.
func (p *peers) drain() map[string]*grpc.ClientConn {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
	conns := p.conns
	p.conns = nil
	return conns
}
