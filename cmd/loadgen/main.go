// Command loadgen drives real HTTP/2 TCP traffic against cmd/server using
// either a standard generated gRPC client (proving wire compatibility with
// every server engine) or a hyperpb-rw client.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"math/rand"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tillknuesting/grpc-protobuf-perf-demo/gen/pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:50051", "gRPC server address")
	rpcName := flag.String("rpc", "all", "RPC workload: log | orders | telemetry | entities200 | all")
	total := flag.Int("n", 1000, "requests per workload")
	concurrency := flag.Int("c", 4, "concurrent workers")
	flag.Parse()

	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("dial %s: %v", *addr, err)
	}
	defer conn.Close()

	client := pb.NewGatewayServiceClient(conn)

	logReq := pb.SampleLogRecord()
	orderReq := pb.SampleOrderBatch(150)
	telReq := pb.SampleTelemetryFrame(2000)
	entities := pb.SampleEntities()

	run := func(name string, fn func(ctx context.Context, i int) error) {
		var idx atomic.Int64
		var errs atomic.Int64
		var wg sync.WaitGroup
		start := time.Now()
		for w := 0; w < *concurrency; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				ctx := context.Background()
				for {
					n := int(idx.Add(1) - 1)
					if n >= *total {
						return
					}
					if err := fn(ctx, n); err != nil {
						errs.Add(1)
					}
				}
			}()
		}
		wg.Wait()
		elapsed := time.Since(start)
		rps := float64(*total) / elapsed.Seconds()
		avg := elapsed / time.Duration(*total)
		fmt.Printf("%-14s n=%-5d c=%-2d total=%-8s avg=%-10s throughput=%8.0f req/s errs=%d\n",
			name, *total, *concurrency, elapsed.Round(time.Millisecond), avg.Round(time.Microsecond), rps, errs.Load())
	}

	rng := rand.New(rand.NewSource(42))
	order := rng.Perm(*total)

	if *rpcName == "all" || *rpcName == "log" {
		run("EnrichLog", func(ctx context.Context, _ int) error {
			_, err := client.EnrichLog(ctx, logReq)
			return err
		})
	}
	if *rpcName == "all" || *rpcName == "orders" {
		run("OrderBatch150", func(ctx context.Context, _ int) error {
			_, err := client.IngestOrderBatch(ctx, orderReq)
			return err
		})
	}
	if *rpcName == "all" || *rpcName == "telemetry" {
		run("Telemetry2k", func(ctx context.Context, _ int) error {
			_, err := client.IngestTelemetry(ctx, telReq)
			return err
		})
	}
	if *rpcName == "all" || *rpcName == "entities200" {
		run("Entities200", func(ctx context.Context, i int) error {
			eIdx := order[i] % pb.NumEntities
			_, err := client.HandleEntityByIndex(ctx, eIdx, entities[eIdx])
			return err
		})
	}
}
