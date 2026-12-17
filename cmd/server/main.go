// Command server runs the enterprise.v1.GatewayService gRPC microservice with
// a selectable protobuf serialization engine:
//
//   - -engine=std      stock google.golang.org/protobuf (or tillknuesting/protobuf-go
//     when built with the 1-line go.mod/go.work replace)
//   - -engine=vt       vtprotobuf codegen via pkg/vtcodec
//   - -engine=hyperpb  tillknuesting/hyperpb-go (hyperpb-rw Tier 1+2+3) via pkg/hypergrpc
package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/tillknuesting/grpc-protobuf-perf-demo/gen/pb"
	"github.com/tillknuesting/grpc-protobuf-perf-demo/internal/service"
	"github.com/tillknuesting/grpc-protobuf-perf-demo/pkg/hypergrpc"
	"github.com/tillknuesting/grpc-protobuf-perf-demo/pkg/vtcodec"
	"google.golang.org/grpc"
)

func main() {
	engine := flag.String("engine", "std", "serialization engine: std | vt | hyperpb | hypergen-gc | hypergen-pooled")
	addr := flag.String("addr", ":50051", "listen address")
	flag.Parse()

	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatalf("listen %s: %v", *addr, err)
	}

	var srv *grpc.Server
	start := time.Now()
	switch *engine {
	case "std":
		srv = grpc.NewServer()
		pb.RegisterGatewayServiceServer(srv, service.NewStdServer())
	case "vt":
		srv = grpc.NewServer(grpc.ForceServerCodecV2(vtcodec.New()))
		pb.RegisterGatewayServiceServer(srv, service.NewStdServer())
	case "hyperpb":
		schema := service.CompileHyperSchema()
		srv = grpc.NewServer(grpc.ForceServerCodecV2(hypergrpc.NewCodec()))
		service.NewHyperServer(schema).Register(srv)
	case "hypergen-gc":
		srv = grpc.NewServer(grpc.ForceServerCodecV2(hypergrpc.NewCodec()))
		service.NewHyperGenServer().RegisterGCSafe(srv)
	case "hypergen-pooled":
		srv = grpc.NewServer(grpc.ForceServerCodecV2(hypergrpc.NewCodec()))
		service.NewHyperGenServer().RegisterPooled(srv)
	default:
		log.Fatalf("unknown -engine %q (want std, vt, hyperpb, hypergen-gc, or hypergen-pooled)", *engine)
	}

	fmt.Printf("GatewayService (%d RPCs) listening on %s with engine=%s (startup %s)\n",
		3+pb.NumEntities, lis.Addr(), *engine, time.Since(start).Round(time.Microsecond))

	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		<-sigCh
		fmt.Println("\nshutting down gRPC server...")
		srv.GracefulStop()
	}()

	if err := srv.Serve(lis); err != nil {
		log.Fatalf("serve: %v", err)
	}
}
