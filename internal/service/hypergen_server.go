package service

import (
	"context"
	"math"

	"github.com/tillknuesting/grpc-protobuf-perf-demo/gen/hpb"
	"github.com/tillknuesting/grpc-protobuf-perf-demo/pkg/hypergrpc"
	"google.golang.org/grpc"
)

// HyperGenServer implements the standard generated hpb.GatewayServiceServer
// interface emitted by protoc-gen-go-hyperpb (grpc=true).
//
// Notice there are ZERO manual MustBind[S] structs and ZERO manual
// CompileMessageDescriptor calls. The exact same handler code runs in:
//   - 100% GC-safe mode:  RegisterGCSafe(srv)  (safe to retain req/resp forever)
//   - 0-alloc pooled mode: RegisterPooled(srv) (opt-in pooled arenas via RespArena(ctx))
type HyperGenServer struct{}

var _ hpb.GatewayServiceServer = (*HyperGenServer)(nil)

// NewHyperGenServer eagerly initializes the compiled shared hyperpb.Library
// for enterprise.proto and returns a ready HyperGenServer.
func NewHyperGenServer() *HyperGenServer {
	hpb.InitHyperFile_enterprise_proto()
	return &HyperGenServer{}
}

// RegisterGCSafe registers HyperGenServer via the standard generated
// hpb.RegisterGatewayServiceServer (1 GC-managed arena per RPC; zero lifetime
// footguns).
func (s *HyperGenServer) RegisterGCSafe(srv grpc.ServiceRegistrar) {
	hpb.RegisterGatewayServiceServer(srv, s)
}

// RegisterPooled registers the exact same HyperGenServer with opt-in pooled
// arenas and zero-copy gRPC frame pinning.
func (s *HyperGenServer) RegisterPooled(srv grpc.ServiceRegistrar) {
	raw := hpb.GatewayServiceHyperMethods()
	specs := make([]hypergrpc.TypedMethodSpec, len(raw))
	for i, m := range raw {
		specs[i] = hypergrpc.TypedMethodSpec{
			Name:    m.Name,
			ReqType: m.ReqType,
			Invoke:  m.Invoke,
		}
	}
	hypergrpc.RegisterPooledTypedService(srv, hpb.GatewayService_ServiceName, s, specs)
}

func (s *HyperGenServer) EnrichLog(_ context.Context, req *hpb.LogRecord) (*hpb.LogRecord, error) {
	req.SetService("checkout-api-v2")
	req.SetFields("enriched_by", "edge-gateway-eu1")
	req.SetFields("edge_pop", "fra-01")
	return req, nil
}

func (s *HyperGenServer) IngestOrderBatch(ctx context.Context, req *hpb.OrderBatch) (*hpb.OrderBatchSummary, error) {
	resp := hpb.NewOrderBatchSummaryIn(hypergrpc.RespArena(ctx))
	resp.SetBatchId(req.GetBatchId())

	n := req.OrdersLen()
	var totalCents int64
	var itemCount int32
	for i := 0; i < n; i++ {
		ord := req.OrdersAt(i)
		cents := ord.GetTotalCents()
		totalCents += cents
		itemCount += int32(ord.ItemsLen())
		reg := ord.GetRegion()
		prev, _ := resp.GetCentsByRegion(reg)
		resp.SetCentsByRegion(reg, prev+cents)
	}
	resp.SetOrderCount(int32(n))
	resp.SetItemCount(itemCount)
	resp.SetTotalCents(totalCents)
	return resp, nil
}

func (s *HyperGenServer) IngestTelemetry(ctx context.Context, req *hpb.TelemetryFrame) (*hpb.TelemetryAck, error) {
	resp := hpb.NewTelemetryAckIn(hypergrpc.RespArena(ctx))
	resp.SetDeviceId(req.GetDeviceId())

	if vals, ok := req.ReadingsSlice(); ok {
		n := len(vals)
		if n == 0 {
			return resp, nil
		}
		minVal := math.Inf(1)
		maxVal := math.Inf(-1)
		var sum float64
		for _, v := range vals {
			if v < minVal {
				minVal = v
			}
			if v > maxVal {
				maxVal = v
			}
			sum += v
		}
		resp.SetSampleCount(int32(n))
		resp.SetMinReading(minVal)
		resp.SetMaxReading(maxVal)
		resp.SetAvgReading(sum / float64(n))
		return resp, nil
	}

	n := req.ReadingsLen()
	if n == 0 {
		return resp, nil
	}
	minVal := math.Inf(1)
	maxVal := math.Inf(-1)
	var sum float64
	for i := 0; i < n; i++ {
		v := req.ReadingsAt(i)
		if v < minVal {
			minVal = v
		}
		if v > maxVal {
			maxVal = v
		}
		sum += v
	}
	resp.SetSampleCount(int32(n))
	resp.SetMinReading(minVal)
	resp.SetMaxReading(maxVal)
	resp.SetAvgReading(sum / float64(n))
	return resp, nil
}
