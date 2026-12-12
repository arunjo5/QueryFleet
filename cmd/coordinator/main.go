package main

import (
	"context"
	"encoding/csv"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protojson"

	"queryfleet/internal/cluster"
	pb "queryfleet/internal/rpcpb"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context) error {
	listen := flag.String("listen", "127.0.0.1:50051", "gRPC server address")
	root := flag.String("data", "data/tpch-sf1", "directory containing table directories")
	addr := flag.String("addr", "127.0.0.1:50051", "coordinator address in client mode")
	query := flag.String("query", "", "run SQL as a client (- reads stdin)")
	show := flag.Bool("status", false, "print worker and task status as JSON")
	wait := flag.Int("wait-workers", 0, "wait for this many live workers before printing status")
	timeout := flag.Duration("timeout", 5*time.Minute, "client deadline")
	flag.Parse()
	if flag.NArg() != 0 || *wait < 0 || (*wait > 0 && !*show) || (*show && *query != "") {
		return fmt.Errorf("use server mode, -query SQL, or -status [-wait-workers N]")
	}
	if *show || *query != "" {
		if *query == "-" {
			data, err := io.ReadAll(os.Stdin)
			if err != nil {
				return err
			}
			*query = string(data)
		}
		ctx, cancel := context.WithTimeout(ctx, *timeout)
		defer cancel()
		conn, err := cluster.Dial(*addr)
		if err != nil {
			return err
		}
		defer conn.Close()
		client := pb.NewCoordinatorClient(conn)
		if *show {
			return printStatus(ctx, client, *wait)
		}
		return printRows(ctx, client, *query, os.Stdout)
	}
	tables, err := cluster.Tables(*root)
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	server := grpc.NewServer()
	pb.RegisterCoordinatorServer(server, cluster.NewCoordinator(tables, 10*time.Second))
	log.Printf("coordinator listening on %s", listener.Addr())
	return cluster.Serve(ctx, server, listener)
}

func printStatus(ctx context.Context, c pb.CoordinatorClient, wait int) error {
	for {
		info, err := c.Status(ctx, &pb.Empty{}, grpc.WaitForReady(true))
		if err != nil {
			return err
		}
		if len(info.Workers) >= wait {
			fmt.Println(protojson.MarshalOptions{Indent: "  ", EmitDefaultValues: true}.Format(info))
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for %d workers: %w", wait, ctx.Err())
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func printRows(ctx context.Context, c pb.CoordinatorClient, sql string, dst io.Writer) error {
	op, err := cluster.Query(ctx, c, sql)
	if err != nil {
		return err
	}
	defer op.Close()
	out := csv.NewWriter(dst)
	row := make([]string, op.Schema().NumFields())
	for i, f := range op.Schema().Fields() {
		row[i] = f.Name
	}
	if err := out.Write(row); err != nil {
		return err
	}
	for {
		b, err := op.Next(ctx)
		if err == io.EOF {
			out.Flush()
			return out.Error()
		}
		if err != nil {
			return err
		}
		for i := range int(b.NumRows()) {
			for j, col := range b.Columns() {
				row[j] = col.ValueStr(i)
			}
			if err := out.Write(row); err != nil {
				b.Release()
				return err
			}
		}
		b.Release()
		out.Flush()
		if err := out.Error(); err != nil {
			return err
		}
	}
}
