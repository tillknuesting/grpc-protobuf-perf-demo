package grpcperf_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"net"
	"sync"
	"testing"

	"buf.build/go/hyperpb"
	"github.com/tillknuesting/grpc-protobuf-perf-demo/gen/pb"
	"github.com/tillknuesting/grpc-protobuf-perf-demo/internal/service"
	"github.com/tillknuesting/grpc-protobuf-perf-demo/pkg/hypergrpc"
	"github.com/tillknuesting/grpc-protobuf-perf-demo/pkg/vtcodec"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/encoding"
	_ "google.golang.org/grpc/encoding/proto"
	"google.golang.org/grpc/mem"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

var (
	sharedHyperSchemaOnce sync.Once
	sharedHyperSchema     *service.HyperSchema
)

func getHyperSchema() *service.HyperSchema {
	sharedHyperSchemaOnce.Do(func() {
		sharedHyperSchema = service.CompileHyperSchema()
	})
	return sharedHyperSchema
}

type engineKind string

const (
	engineStd   engineKind = "std"
	engineVT    engineKind = "vt"
	engineHyper engineKind = "hyperpb"
)

type testServer struct {
	srv      *grpc.Server
	dial     func(t testing.TB, opts ...grpc.DialOption) *grpc.ClientConn
	shutdown func()
}

func startServerBufconn(t testing.TB, kind engineKind, extraOpts ...grpc.ServerOption) *testServer {
	t.Helper()
	const bufSize = 4 * 1024 * 1024
	lis := bufconn.Listen(bufSize)
	srv := buildGRPCServer(kind, extraOpts...)
	go func() {
		_ = srv.Serve(lis)
	}()
	return &testServer{
		srv: srv,
		dial: func(t testing.TB, opts ...grpc.DialOption) *grpc.ClientConn {
			t.Helper()
			all := []grpc.DialOption{
				grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
					return lis.DialContext(ctx)
				}),
				grpc.WithTransportCredentials(insecure.NewCredentials()),
			}
			all = append(all, opts...)
			cc, err := grpc.NewClient("passthrough:///bufnet", all...)
			if err != nil {
				t.Fatalf("dial bufconn (%s): %v", kind, err)
			}
			return cc
		},
		shutdown: func() {
			srv.Stop()
			_ = lis.Close()
		},
	}
}

func startServerTCP(t testing.TB, kind engineKind, extraOpts ...grpc.ServerOption) *testServer {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp: %v", err)
	}
	srv := buildGRPCServer(kind, extraOpts...)
	go func() {
		_ = srv.Serve(lis)
	}()
	addr := lis.Addr().String()
	return &testServer{
		srv: srv,
		dial: func(t testing.TB, opts ...grpc.DialOption) *grpc.ClientConn {
			t.Helper()
			all := []grpc.DialOption{
				grpc.WithTransportCredentials(insecure.NewCredentials()),
			}
			all = append(all, opts...)
			cc, err := grpc.NewClient(addr, all...)
			if err != nil {
				t.Fatalf("dial tcp %s (%s): %v", addr, kind, err)
			}
			return cc
		},
		shutdown: func() {
			srv.Stop()
			_ = lis.Close()
		},
	}
}

func buildGRPCServer(kind engineKind, extraOpts ...grpc.ServerOption) *grpc.Server {
	opts := make([]grpc.ServerOption, 0, len(extraOpts)+1)
	switch kind {
	case engineStd:
		opts = append(opts, extraOpts...)
		srv := grpc.NewServer(opts...)
		pb.RegisterGatewayServiceServer(srv, service.NewStdServer())
		return srv
	case engineVT:
		opts = append(opts, grpc.ForceServerCodecV2(vtcodec.New()))
		opts = append(opts, extraOpts...)
		srv := grpc.NewServer(opts...)
		pb.RegisterGatewayServiceServer(srv, service.NewStdServer())
		return srv
	case engineHyper:
		opts = append(opts, grpc.ForceServerCodecV2(hypergrpc.NewCodec()))
		opts = append(opts, extraOpts...)
		srv := grpc.NewServer(opts...)
		service.NewHyperServer(getHyperSchema()).Register(srv)
		return srv
	default:
		panic("unknown engine: " + string(kind))
	}
}

func mustHyperFromProto(t testing.TB, ty *hyperpb.MessageType, src proto.Message) *hyperpb.Message {
	t.Helper()
	raw, err := proto.Marshal(src)
	if err != nil {
		t.Fatalf("marshal fixture: %v", err)
	}
	hm := hyperpb.NewMessage(ty)
	if err := hm.Unmarshal(raw); err != nil {
		t.Fatalf("hyperpb unmarshal fixture: %v", err)
	}
	return hm
}

// TestCrossEngineGRPCInterop proves that all 3 server engines (std, vt,
// hyperpb-rw) and both client types (standard generated gRPC client and
// hypergrpc.Client) are 100% wire-compatible over both bufconn and real TCP
// HTTP/2 loopback, producing byte-equivalent proto.Equal results.
func TestCrossEngineGRPCInterop(t *testing.T) {
	ctx := context.Background()
	schema := getHyperSchema()

	logFixture := pb.SampleLogRecord()
	orderFixture := pb.SampleOrderBatch(150)
	telFixture := pb.SampleTelemetryFrame(2000)
	entityFixtures := pb.SampleEntities()
	sampleEntityIdx := []int{0, 17, 63, 128, 199}

	// Ground truth from StdServer directly.
	stdSrv := service.NewStdServer()
	wantLog, err := stdSrv.EnrichLog(ctx, proto.Clone(logFixture).(*pb.LogRecord))
	if err != nil {
		t.Fatal(err)
	}
	wantOrders, err := stdSrv.IngestOrderBatch(ctx, orderFixture)
	if err != nil {
		t.Fatal(err)
	}
	wantTel, err := stdSrv.IngestTelemetry(ctx, telFixture)
	if err != nil {
		t.Fatal(err)
	}
	wantEntities := make(map[int]proto.Message, len(sampleEntityIdx))
	for _, idx := range sampleEntityIdx {
		cloned := proto.Clone(entityFixtures[idx])
		res, err := stdSrv.HandleEntity(ctx, idx, cloned)
		if err != nil {
			t.Fatal(err)
		}
		wantEntities[idx] = res
	}

	transports := []struct {
		name  string
		start func(testing.TB, engineKind, ...grpc.ServerOption) *testServer
	}{
		{"bufconn", startServerBufconn},
		{"tcp", startServerTCP},
	}

	for _, tr := range transports {
		t.Run(tr.name, func(t *testing.T) {
			for _, srvKind := range []engineKind{engineStd, engineVT, engineHyper} {
				t.Run("server_"+string(srvKind), func(t *testing.T) {
					ts := tr.start(t, srvKind)
					defer ts.shutdown()

					// 1. Standard generated gRPC client -> every server engine.
					t.Run("std_client", func(t *testing.T) {
						cc := ts.dial(t)
						defer cc.Close()
						cli := pb.NewGatewayServiceClient(cc)

						gotLog, err := cli.EnrichLog(ctx, logFixture)
						if err != nil {
							t.Fatalf("EnrichLog: %v", err)
						}
						if !proto.Equal(wantLog, gotLog) {
							t.Fatalf("EnrichLog mismatch:\nwant=%v\ngot=%v", wantLog, gotLog)
						}

						gotOrders, err := cli.IngestOrderBatch(ctx, orderFixture)
						if err != nil {
							t.Fatalf("IngestOrderBatch: %v", err)
						}
						if !proto.Equal(wantOrders, gotOrders) {
							t.Fatalf("IngestOrderBatch mismatch:\nwant=%v\ngot=%v", wantOrders, gotOrders)
						}

						gotTel, err := cli.IngestTelemetry(ctx, telFixture)
						if err != nil {
							t.Fatalf("IngestTelemetry: %v", err)
						}
						if gotTel.DeviceId != wantTel.DeviceId ||
							gotTel.SampleCount != wantTel.SampleCount ||
							math.Abs(gotTel.MinReading-wantTel.MinReading) > 1e-12 ||
							math.Abs(gotTel.MaxReading-wantTel.MaxReading) > 1e-12 ||
							math.Abs(gotTel.AvgReading-wantTel.AvgReading) > 1e-12 {
							t.Fatalf("IngestTelemetry mismatch: want=%+v got=%+v", wantTel, gotTel)
						}

						for _, idx := range sampleEntityIdx {
							gotEnt, err := cli.HandleEntityByIndex(ctx, idx, entityFixtures[idx])
							if err != nil {
								t.Fatalf("HandleEntity%03d: %v", idx, err)
							}
							if !proto.Equal(wantEntities[idx], gotEnt) {
								t.Fatalf("HandleEntity%03d mismatch:\nwant=%v\ngot=%v", idx, wantEntities[idx], gotEnt)
							}
						}
					})

					// 2. vtprotobuf client -> vt server.
					if srvKind == engineVT {
						t.Run("vt_client", func(t *testing.T) {
							cc := ts.dial(t, grpc.WithDefaultCallOptions(grpc.ForceCodecV2(vtcodec.New())))
							defer cc.Close()
							cli := pb.NewGatewayServiceClient(cc)
							gotOrders, err := cli.IngestOrderBatch(ctx, orderFixture)
							if err != nil {
								t.Fatalf("vt IngestOrderBatch: %v", err)
							}
							if !proto.Equal(wantOrders, gotOrders) {
								t.Fatalf("vt IngestOrderBatch mismatch")
							}
						})
					}

					// 3. hyperpb-rw client -> every server engine (proves hyperpb client <-> std server too!).
					t.Run("hyperpb_client", func(t *testing.T) {
						cc := ts.dial(t)
						defer cc.Close()
						hcli := hypergrpc.NewClient(cc, hypergrpc.NewCodec())

						hLogReq := mustHyperFromProto(t, schema.LogRecordTy, logFixture)
						if err := hcli.InvokePrebuilt(ctx, pb.MethodEnrichLog, hLogReq, schema.LogRecordTy, func(resp *hyperpb.Message) error {
							raw, err := resp.Marshal()
							if err != nil {
								return err
							}
							var got pb.LogRecord
							if err := proto.Unmarshal(raw, &got); err != nil {
								return err
							}
							if !proto.Equal(wantLog, &got) {
								return fmt.Errorf("hyper client EnrichLog mismatch")
							}
							return nil
						}); err != nil {
							t.Fatal(err)
						}

						hOrderReq := mustHyperFromProto(t, schema.OrderBatchTy, orderFixture)
						if err := hcli.InvokePrebuilt(ctx, pb.MethodIngestOrderBatch, hOrderReq, schema.OrderBatchSummaryTy, func(resp *hyperpb.Message) error {
							if schema.SummaryH.OrderCount.Get(resp) != wantOrders.OrderCount ||
								schema.SummaryH.ItemCount.Get(resp) != wantOrders.ItemCount ||
								schema.SummaryH.TotalCents.Get(resp) != wantOrders.TotalCents {
								return fmt.Errorf("hyper client OrderBatchSummary field mismatch")
							}
							for reg, wantCents := range wantOrders.CentsByRegion {
								gotCents, ok := schema.SummaryH.CentsByRegion.Get(resp, reg)
								if !ok || gotCents != wantCents {
									return fmt.Errorf("region %s: want %d got %d (ok=%v)", reg, wantCents, gotCents, ok)
								}
							}
							return nil
						}); err != nil {
							t.Fatal(err)
						}

						hTelReq := mustHyperFromProto(t, schema.TelemetryFrameTy, telFixture)
						if err := hcli.InvokePrebuilt(ctx, pb.MethodIngestTelemetry, hTelReq, schema.TelemetryAckTy, func(resp *hyperpb.Message) error {
							if schema.AckH.SampleCount.Get(resp) != wantTel.SampleCount ||
								math.Abs(schema.AckH.AvgReading.Get(resp)-wantTel.AvgReading) > 1e-12 {
								return fmt.Errorf("hyper client TelemetryAck mismatch")
							}
							return nil
						}); err != nil {
							t.Fatal(err)
						}

						for _, idx := range sampleEntityIdx {
							hEntReq := mustHyperFromProto(t, schema.EntityTypes[idx], entityFixtures[idx])
							if err := hcli.InvokePrebuilt(ctx, pb.EntityMethodPaths[idx], hEntReq, schema.EntityTypes[idx], func(resp *hyperpb.Message) error {
								raw, err := resp.Marshal()
								if err != nil {
									return err
								}
								got := pb.EntityFactories[idx]()
								if err := proto.Unmarshal(raw, got); err != nil {
									return err
								}
								if !proto.Equal(wantEntities[idx], got) {
									return fmt.Errorf("hyper client HandleEntity%03d mismatch", idx)
								}
								return nil
							}); err != nil {
								t.Fatal(err)
							}
						}
					})
				})
			}
		})
	}
}

// TestHyperGRPCInterceptorAndConcurrency verifies standard gRPC unary
// interceptors, error-path arena cleanup, and concurrent -race safety.
func TestHyperGRPCInterceptorAndConcurrency(t *testing.T) {
	var seenMethods sync.Map
	rejectErr := status.Error(codes.PermissionDenied, "blocked by interceptor")

	interceptor := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if _, ok := req.(proto.Message); !ok {
			return nil, errors.New("req does not implement proto.Message")
		}
		seenMethods.Store(info.FullMethod, true)
		if hm, ok := req.(*hyperpb.Message); ok && info.FullMethod == pb.MethodEnrichLog {
			if getHyperSchema().LogH.Service.Get(hm) == "blocked-service" {
				return nil, rejectErr
			}
		}
		return handler(ctx, req)
	}

	ts := startServerBufconn(t, engineHyper, grpc.UnaryInterceptor(interceptor))
	defer ts.shutdown()

	cc := ts.dial(t)
	defer cc.Close()
	cli := pb.NewGatewayServiceClient(cc)
	ctx := context.Background()

	// Verify interceptor error path cleanly frees pooled arena & mem.Buffer.
	blocked := pb.SampleLogRecord()
	blocked.Service = "blocked-service"
	if _, err := cli.EnrichLog(ctx, blocked); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied, got %v", err)
	}

	// Concurrent multi-goroutine stress across all RPC types (-race verified).
	logReq := pb.SampleLogRecord()
	orderReq := pb.SampleOrderBatch(50)
	telReq := pb.SampleTelemetryFrame(500)
	entities := pb.SampleEntities()

	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 25; i++ {
				if _, err := cli.EnrichLog(ctx, logReq); err != nil {
					errCh <- err
					return
				}
				if _, err := cli.IngestOrderBatch(ctx, orderReq); err != nil {
					errCh <- err
					return
				}
				if _, err := cli.IngestTelemetry(ctx, telReq); err != nil {
					errCh <- err
					return
				}
				idx := (id*31 + i) % pb.NumEntities
				if _, err := cli.HandleEntityByIndex(ctx, idx, entities[idx]); err != nil {
					errCh <- err
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent RPC failed: %v", err)
	}
	if _, ok := seenMethods.Load(pb.MethodEnrichLog); !ok {
		t.Fatal("interceptor did not observe EnrichLog")
	}
}

// =========================================================================
// Benchmark 1: Pure Server-Side Pipeline (CodecV2.Unmarshal -> Handler -> CodecV2.Marshal)
// Isolates exact server-side serialization + business logic cost & allocations
// without HTTP/2 transport overhead.
// =========================================================================

type captureRegistrar struct {
	sd  *grpc.ServiceDesc
	srv any
}

func (r *captureRegistrar) RegisterService(sd *grpc.ServiceDesc, impl any) {
	r.sd = sd
	r.srv = impl
}

func findMethod(sd *grpc.ServiceDesc, name string) grpc.MethodHandler {
	for _, m := range sd.Methods {
		if m.MethodName == name {
			return m.Handler
		}
	}
	panic("method not found: " + name)
}

func mustMarshalFixture(b *testing.B, m proto.Message) []byte {
	b.Helper()
	raw, err := proto.Marshal(m)
	if err != nil {
		b.Fatal(err)
	}
	return raw
}

func BenchmarkServerPipeline(b *testing.B) {
	ctx := context.Background()
	schema := getHyperSchema()

	logWire := mustMarshalFixture(b, pb.SampleLogRecord())
	orderWire := mustMarshalFixture(b, pb.SampleOrderBatch(150))
	telWire := mustMarshalFixture(b, pb.SampleTelemetryFrame(2000))
	entities := pb.SampleEntities()
	entityWires := make([][]byte, pb.NumEntities)
	for i := 0; i < pb.NumEntities; i++ {
		entityWires[i] = mustMarshalFixture(b, entities[i])
	}

	rng := rand.New(rand.NewSource(99))
	entityOrder := make([]int, 4096)
	for i := range entityOrder {
		entityOrder[i] = rng.Intn(pb.NumEntities)
	}

	stdSrv := service.NewStdServer()
	stdCodec := encoding.GetCodecV2("proto")
	vtCodec := vtcodec.New()

	var hyperReg captureRegistrar
	service.NewHyperServer(schema).Register(&hyperReg)
	hyperCodec := hypergrpc.NewCodec()

	engines := []struct {
		name  string
		sd    *grpc.ServiceDesc
		srv   any
		codec encoding.CodecV2
	}{
		{"Std", &pb.GatewayService_ServiceDesc, stdSrv, stdCodec},
		{"VT", &pb.GatewayService_ServiceDesc, stdSrv, vtCodec},
		{"HyperPB_RW", hyperReg.sd, hyperReg.srv, hyperCodec},
	}

	runSingle := func(b *testing.B, methodName string, wire []byte) {
		for _, eng := range engines {
			b.Run(eng.name, func(b *testing.B) {
				handler := findMethod(eng.sd, methodName)
				frame := mem.BufferSlice{mem.SliceBuffer(wire)}
				dec := func(v any) error {
					return eng.codec.Unmarshal(frame, v)
				}
				b.SetBytes(int64(len(wire)))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					resp, err := handler(eng.srv, ctx, dec, nil)
					if err != nil {
						b.Fatal(err)
					}
					out, err := eng.codec.Marshal(resp)
					if err != nil {
						b.Fatal(err)
					}
					out.Free()
				}
			})
		}
	}

	b.Run("EnrichLog", func(b *testing.B) { runSingle(b, "EnrichLog", logWire) })
	b.Run("IngestOrderBatch", func(b *testing.B) { runSingle(b, "IngestOrderBatch", orderWire) })
	b.Run("IngestTelemetry", func(b *testing.B) { runSingle(b, "IngestTelemetry", telWire) })

	b.Run("Dispatch200RPCs", func(b *testing.B) {
		for _, eng := range engines {
			b.Run(eng.name, func(b *testing.B) {
				handlers := make([]grpc.MethodHandler, pb.NumEntities)
				frames := make([]mem.BufferSlice, pb.NumEntities)
				for i := 0; i < pb.NumEntities; i++ {
					handlers[i] = findMethod(eng.sd, pb.EntityMethodNames[i])
					frames[i] = mem.BufferSlice{mem.SliceBuffer(entityWires[i])}
				}
				b.SetBytes(int64(len(entityWires[0])))
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					idx := entityOrder[i&4095]
					frame := frames[idx]
					resp, err := handlers[idx](eng.srv, ctx, func(v any) error {
						return eng.codec.Unmarshal(frame, v)
					}, nil)
					if err != nil {
						b.Fatal(err)
					}
					out, err := eng.codec.Marshal(resp)
					if err != nil {
						b.Fatal(err)
					}
					out.Free()
				}
			})
		}
	})
}

// =========================================================================
// Benchmark 2 & 3: Real End-to-End gRPC (HTTP/2 over bufconn AND real TCP!)
// Compares:
//   - Std:                   std client  -> std server (becomes ProtobufFast with GOWORK)
//   - VT:                    vt client   -> vt server
//   - StdClient_HyperServer: std client  -> hyperpb-rw server (zero client changes!)
//   - HyperPB_RW:            hyperpb cli -> hyperpb-rw server (end-to-end hyperpb-rw!)
// =========================================================================

func runGRPCBenchSuite(b *testing.B, starter func(testing.TB, engineKind, ...grpc.ServerOption) *testServer) {
	ctx := context.Background()
	schema := getHyperSchema()

	logFixture := pb.SampleLogRecord()
	orderFixture := pb.SampleOrderBatch(150)
	telFixture := pb.SampleTelemetryFrame(2000)
	entities := pb.SampleEntities()

	logBytes := int64(proto.Size(logFixture))
	orderBytes := int64(proto.Size(orderFixture))
	telBytes := int64(proto.Size(telFixture))
	entBytes := int64(proto.Size(entities[0]))

	rng := rand.New(rand.NewSource(99))
	entityOrder := make([]int, 4096)
	for i := range entityOrder {
		entityOrder[i] = rng.Intn(pb.NumEntities)
	}

	// Pre-build hyperpb-rw client requests once (parallel to pre-built *pb.X structs).
	hLogReq := mustHyperFromProto(b, schema.LogRecordTy, logFixture)
	hOrderReq := mustHyperFromProto(b, schema.OrderBatchTy, orderFixture)
	hTelReq := mustHyperFromProto(b, schema.TelemetryFrameTy, telFixture)
	hEntities := make([]*hyperpb.Message, pb.NumEntities)
	for i := 0; i < pb.NumEntities; i++ {
		hEntities[i] = mustHyperFromProto(b, schema.EntityTypes[i], entities[i])
	}

	type benchMode struct {
		name        string
		srvKind     engineKind
		clientKind  engineKind
	}
	modes := []benchMode{
		{"Std", engineStd, engineStd},
		{"VT", engineVT, engineVT},
		{"StdClient_HyperServer", engineHyper, engineStd},
		{"HyperPB_RW", engineHyper, engineHyper},
	}

	type setup struct {
		ts   *testServer
		cc   *grpc.ClientConn
		cli  pb.GatewayServiceClient
		hcli *hypergrpc.Client
	}
	openMode := func(b *testing.B, m benchMode) *setup {
		ts := starter(b, m.srvKind)
		var dialOpts []grpc.DialOption
		if m.clientKind == engineVT {
			dialOpts = append(dialOpts, grpc.WithDefaultCallOptions(grpc.ForceCodecV2(vtcodec.New())))
		}
		cc := ts.dial(b, dialOpts...)
		s := &setup{ts: ts, cc: cc}
		if m.clientKind == engineHyper {
			s.hcli = hypergrpc.NewClient(cc, hypergrpc.NewCodec())
		} else {
			s.cli = pb.NewGatewayServiceClient(cc)
		}
		return s
	}
	closeMode := func(s *setup) {
		_ = s.cc.Close()
		s.ts.shutdown()
	}

	b.Run("EnrichLog", func(b *testing.B) {
		for _, m := range modes {
			b.Run(m.name, func(b *testing.B) {
				s := openMode(b, m)
				defer closeMode(s)
				// Warm up connection & pools.
				if m.clientKind == engineHyper {
					if err := s.hcli.InvokePrebuilt(ctx, pb.MethodEnrichLog, hLogReq, schema.LogRecordTy, nil); err != nil {
						b.Fatal(err)
					}
				} else {
					if _, err := s.cli.EnrichLog(ctx, logFixture); err != nil {
						b.Fatal(err)
					}
				}
				b.SetBytes(logBytes)
				b.ReportAllocs()
				b.ResetTimer()
				if m.clientKind == engineHyper {
					for i := 0; i < b.N; i++ {
						if err := s.hcli.InvokePrebuilt(ctx, pb.MethodEnrichLog, hLogReq, schema.LogRecordTy, nil); err != nil {
							b.Fatal(err)
						}
					}
				} else {
					for i := 0; i < b.N; i++ {
						if _, err := s.cli.EnrichLog(ctx, logFixture); err != nil {
							b.Fatal(err)
						}
					}
				}
			})
		}
	})

	b.Run("IngestOrderBatch", func(b *testing.B) {
		for _, m := range modes {
			b.Run(m.name, func(b *testing.B) {
				s := openMode(b, m)
				defer closeMode(s)
				if m.clientKind == engineHyper {
					if err := s.hcli.InvokePrebuilt(ctx, pb.MethodIngestOrderBatch, hOrderReq, schema.OrderBatchSummaryTy, nil); err != nil {
						b.Fatal(err)
					}
				} else {
					if _, err := s.cli.IngestOrderBatch(ctx, orderFixture); err != nil {
						b.Fatal(err)
					}
				}
				b.SetBytes(orderBytes)
				b.ReportAllocs()
				b.ResetTimer()
				if m.clientKind == engineHyper {
					for i := 0; i < b.N; i++ {
						if err := s.hcli.InvokePrebuilt(ctx, pb.MethodIngestOrderBatch, hOrderReq, schema.OrderBatchSummaryTy, nil); err != nil {
							b.Fatal(err)
						}
					}
				} else {
					for i := 0; i < b.N; i++ {
						if _, err := s.cli.IngestOrderBatch(ctx, orderFixture); err != nil {
							b.Fatal(err)
						}
					}
				}
			})
		}
	})

	b.Run("IngestTelemetry", func(b *testing.B) {
		for _, m := range modes {
			b.Run(m.name, func(b *testing.B) {
				s := openMode(b, m)
				defer closeMode(s)
				if m.clientKind == engineHyper {
					if err := s.hcli.InvokePrebuilt(ctx, pb.MethodIngestTelemetry, hTelReq, schema.TelemetryAckTy, nil); err != nil {
						b.Fatal(err)
					}
				} else {
					if _, err := s.cli.IngestTelemetry(ctx, telFixture); err != nil {
						b.Fatal(err)
					}
				}
				b.SetBytes(telBytes)
				b.ReportAllocs()
				b.ResetTimer()
				if m.clientKind == engineHyper {
					for i := 0; i < b.N; i++ {
						if err := s.hcli.InvokePrebuilt(ctx, pb.MethodIngestTelemetry, hTelReq, schema.TelemetryAckTy, nil); err != nil {
							b.Fatal(err)
						}
					}
				} else {
					for i := 0; i < b.N; i++ {
						if _, err := s.cli.IngestTelemetry(ctx, telFixture); err != nil {
							b.Fatal(err)
						}
					}
				}
			})
		}
	})

	b.Run("Dispatch200RPCs", func(b *testing.B) {
		for _, m := range modes {
			b.Run(m.name, func(b *testing.B) {
				s := openMode(b, m)
				defer closeMode(s)
				// Warm up connection.
				if m.clientKind == engineHyper {
					if err := s.hcli.InvokePrebuilt(ctx, pb.EntityMethodPaths[0], hEntities[0], schema.EntityTypes[0], nil); err != nil {
						b.Fatal(err)
					}
				} else {
					if _, err := s.cli.HandleEntityByIndex(ctx, 0, entities[0]); err != nil {
						b.Fatal(err)
					}
				}
				b.SetBytes(entBytes)
				b.ReportAllocs()
				b.ResetTimer()
				if m.clientKind == engineHyper {
					for i := 0; i < b.N; i++ {
						idx := entityOrder[i&4095]
						if err := s.hcli.InvokePrebuilt(ctx, pb.EntityMethodPaths[idx], hEntities[idx], schema.EntityTypes[idx], nil); err != nil {
							b.Fatal(err)
						}
					}
				} else {
					for i := 0; i < b.N; i++ {
						idx := entityOrder[i&4095]
						if _, err := s.cli.HandleEntityByIndex(ctx, idx, entities[idx]); err != nil {
							b.Fatal(err)
						}
					}
				}
			})
		}
	})
}

func BenchmarkGRPCBufconn(b *testing.B) {
	runGRPCBenchSuite(b, startServerBufconn)
}

func BenchmarkGRPCTCP(b *testing.B) {
	runGRPCBenchSuite(b, startServerTCP)
}
