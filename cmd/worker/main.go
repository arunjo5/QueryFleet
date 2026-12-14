package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"

	"queryfleet/internal/cluster"
	pb "queryfleet/internal/rpcpb"
	"queryfleet/internal/shuffle"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	listen := flag.String("listen", "127.0.0.1:50052", "worker gRPC address")
	addr := flag.String("coordinator", "127.0.0.1:50051", "coordinator gRPC address")
	root := flag.String("data", "data/tpch-sf1", "directory containing table directories")
	scratch := flag.String("shuffle-dir", "", "parent directory for temporary shuffle files (defaults to OS temp)")
	id := flag.String("id", "", "worker ID (defaults to hostname and port)")
	flag.Parse()
	if flag.NArg() != 0 {
		return fmt.Errorf("unexpected worker arguments")
	}
	tables, err := cluster.Tables(*root)
	if err != nil {
		return err
	}
	conn, err := cluster.Dial(*addr)
	if err != nil {
		return err
	}
	defer conn.Close()
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	defer listener.Close()
	port := listener.Addr().(*net.TCPAddr).Port
	if *id == "" {
		host, err := os.Hostname()
		if err != nil {
			return err
		}
		*id = fmt.Sprintf("%s:%d", host, port)
	}
	store, err := shuffle.New(*scratch)
	if err != nil {
		return err
	}
	defer store.Close()
	server := grpc.NewServer()
	pb.RegisterWorkerServer(server, &cluster.Worker{Tables: tables, Shuffle: store})
	log.Printf("worker %s listening on %s", *id, listener.Addr())
	go cluster.Maintain(ctx, pb.NewCoordinatorClient(conn), *id, port, 2*time.Second)
	return cluster.Serve(ctx, server, listener)
}
