// Package service implements the enterprise.v1.GatewayService microservice
// twice with identical business logic:
//   - StdServer: standard generated Go structs (used identically by stock
//     google.golang.org/protobuf, vtprotobuf, and tillknuesting/protobuf-go).
//   - HyperServer: tillknuesting/hyperpb-go (hyperpb-rw Tier 1+2+3) using
//     zero-reflection hyperpb.MustBind[S] handles over pkg/hypergrpc.
package service

import (
	"context"
	"math"

	"github.com/tillknuesting/grpc-protobuf-perf-demo/gen/pb"
	"google.golang.org/protobuf/proto"
)

// StdServer implements pb.GatewayServiceServer using standard generated Go
// structs. The exact same implementation powers:
//  1. Stock google.golang.org/protobuf (default gRPC codec)
//  2. vtprotobuf (via pkg/vtcodec)
//  3. tillknuesting/protobuf-go ("protobuf-fast", 1-line go.mod replace)
type StdServer struct{}

// NewStdServer returns a standard GatewayServiceServer.
func NewStdServer() *StdServer { return &StdServer{} }

// EnrichLog simulates an edge-gateway log enrichment RPC: reads an incoming
// LogRecord (~2 KB with a 20-entry map), mutates a scalar field, upserts two
// metadata keys, and returns the enriched record.
func (s *StdServer) EnrichLog(_ context.Context, req *pb.LogRecord) (*pb.LogRecord, error) {
	req.Service = "checkout-api-v2"
	if req.Fields == nil {
		req.Fields = make(map[string]string, 4)
	}
	req.Fields["enriched_by"] = "edge-gateway-eu1"
	req.Fields["edge_pop"] = "fra-01"
	return req, nil
}

// IngestOrderBatch simulates a commerce ingestion RPC: parses an ~85 KB batch
// of 150 nested OrderRecords (Customer -> Address, LineItems, Attrs map) and
// aggregates revenue and item counts by region into an OrderBatchSummary.
func (s *StdServer) IngestOrderBatch(_ context.Context, req *pb.OrderBatch) (*pb.OrderBatchSummary, error) {
	byRegion := make(map[string]int64, 8)
	var totalCents int64
	var itemCount int32
	for _, ord := range req.Orders {
		totalCents += ord.TotalCents
		itemCount += int32(len(ord.Items))
		byRegion[ord.Region] += ord.TotalCents
	}
	return &pb.OrderBatchSummary{
		BatchId:       req.BatchId,
		OrderCount:    int32(len(req.Orders)),
		ItemCount:     itemCount,
		TotalCents:    totalCents,
		CentsByRegion: byRegion,
	}, nil
}

// IngestTelemetry simulates a high-frequency IoT telemetry RPC: parses a ~36 KB
// packed-numeric TelemetryFrame (2,000 float64 readings + 2,000 int64
// timestamps + 2,000 float32 temperatures) and computes summary statistics.
func (s *StdServer) IngestTelemetry(_ context.Context, req *pb.TelemetryFrame) (*pb.TelemetryAck, error) {
	n := len(req.Readings)
	if n == 0 {
		return &pb.TelemetryAck{DeviceId: req.DeviceId}, nil
	}
	minVal := math.Inf(1)
	maxVal := math.Inf(-1)
	var sum float64
	for _, v := range req.Readings {
		if v < minVal {
			minVal = v
		}
		if v > maxVal {
			maxVal = v
		}
		sum += v
	}
	return &pb.TelemetryAck{
		DeviceId:    req.DeviceId,
		SampleCount: int32(n),
		MinReading:  minVal,
		MaxReading:  maxVal,
		AvgReading:  sum / float64(n),
	}, nil
}

// HandleEntity implements all 200 distinct HandleEntity000..HandleEntity199
// RPCs, mutating the entity's Endpoint and upserting a gateway routing header.
func (s *StdServer) HandleEntity(_ context.Context, idx int, in proto.Message) (proto.Message, error) {
	pb.EnrichEntityStruct(idx, in)
	return in, nil
}
