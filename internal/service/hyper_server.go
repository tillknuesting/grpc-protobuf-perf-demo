package service

import (
	"context"
	"math"

	"buf.build/go/hyperpb"
	"github.com/tillknuesting/grpc-protobuf-perf-demo/gen/pb"
	"github.com/tillknuesting/grpc-protobuf-perf-demo/pkg/hypergrpc"
	"google.golang.org/grpc"
)

// Tier 3 zero-reflection typed field handle structs bound once at startup via
// hyperpb.MustBind[S]. Every Get/Set/Slice compiles to a single fixed-offset
// pointer dereference with zero reflection and zero protoreflect boxing.

type logRecordAccess struct {
	Service hyperpb.StringField          `hyperpb:"service"`
	Fields  hyperpb.StringStringMapField `hyperpb:"fields"`
}

type orderBatchAccess struct {
	BatchID hyperpb.StringField      `hyperpb:"batch_id"`
	Orders  hyperpb.MessageListField `hyperpb:"orders"`
}

type orderRecordAccess struct {
	Items      hyperpb.MessageListField    `hyperpb:"items"`
	TotalCents hyperpb.ScalarField[int64]  `hyperpb:"total_cents"`
	Region     hyperpb.StringField         `hyperpb:"region"`
}

type orderBatchSummaryAccess struct {
	BatchID       hyperpb.StringField                 `hyperpb:"batch_id"`
	OrderCount    hyperpb.ScalarField[int32]          `hyperpb:"order_count"`
	ItemCount     hyperpb.ScalarField[int32]          `hyperpb:"item_count"`
	TotalCents    hyperpb.ScalarField[int64]          `hyperpb:"total_cents"`
	CentsByRegion hyperpb.StringScalarMapField[int64] `hyperpb:"cents_by_region"`
}

type telemetryFrameAccess struct {
	DeviceID hyperpb.StringField              `hyperpb:"device_id"`
	Readings hyperpb.ScalarListField[float64] `hyperpb:"readings"`
}

type telemetryAckAccess struct {
	DeviceID    hyperpb.StringField          `hyperpb:"device_id"`
	SampleCount hyperpb.ScalarField[int32]   `hyperpb:"sample_count"`
	MinReading  hyperpb.ScalarField[float64] `hyperpb:"min_reading"`
	MaxReading  hyperpb.ScalarField[float64] `hyperpb:"max_reading"`
	AvgReading  hyperpb.ScalarField[float64] `hyperpb:"avg_reading"`
}

type entityAccess struct {
	Endpoint hyperpb.StringField          `hyperpb:"endpoint"`
	Headers  hyperpb.StringStringMapField `hyperpb:"headers"`
}

// HyperSchema holds the compiled hyperpb.MessageType tables and pre-bound
// Tier 3 handles for all 203 RPCs in enterprise.v1.GatewayService.
// Compiling once at startup shares a single O(1) bytecode VM across all types.
type HyperSchema struct {
	LogRecordTy         *hyperpb.MessageType
	OrderBatchTy        *hyperpb.MessageType
	OrderBatchSummaryTy *hyperpb.MessageType
	TelemetryFrameTy    *hyperpb.MessageType
	TelemetryAckTy      *hyperpb.MessageType
	EntityTypes         [pb.NumEntities]*hyperpb.MessageType

	LogH       logRecordAccess
	BatchH     orderBatchAccess
	OrderH     orderRecordAccess
	SummaryH   orderBatchSummaryAccess
	TelemetryH telemetryFrameAccess
	AckH       telemetryAckAccess
	EntityH    [pb.NumEntities]entityAccess
}

// CompileHyperSchema compiles every message descriptor in enterprise.proto and
// binds all Tier 3 field handles once at process startup.
func CompileHyperSchema() *HyperSchema {
	sc := &HyperSchema{
		LogRecordTy:         hyperpb.CompileMessageDescriptor((&pb.LogRecord{}).ProtoReflect().Descriptor()),
		OrderBatchTy:        hyperpb.CompileMessageDescriptor((&pb.OrderBatch{}).ProtoReflect().Descriptor()),
		OrderBatchSummaryTy: hyperpb.CompileMessageDescriptor((&pb.OrderBatchSummary{}).ProtoReflect().Descriptor()),
		TelemetryFrameTy:    hyperpb.CompileMessageDescriptor((&pb.TelemetryFrame{}).ProtoReflect().Descriptor()),
		TelemetryAckTy:      hyperpb.CompileMessageDescriptor((&pb.TelemetryAck{}).ProtoReflect().Descriptor()),
	}
	sc.LogH = hyperpb.MustBind[logRecordAccess](sc.LogRecordTy)
	sc.BatchH = hyperpb.MustBind[orderBatchAccess](sc.OrderBatchTy)
	sc.OrderH = hyperpb.MustBind[orderRecordAccess](sc.BatchH.Orders.Type())
	sc.SummaryH = hyperpb.MustBind[orderBatchSummaryAccess](sc.OrderBatchSummaryTy)
	sc.TelemetryH = hyperpb.MustBind[telemetryFrameAccess](sc.TelemetryFrameTy)
	sc.AckH = hyperpb.MustBind[telemetryAckAccess](sc.TelemetryAckTy)

	for i := 0; i < pb.NumEntities; i++ {
		ty := hyperpb.CompileMessageDescriptor(pb.EntityDescriptors[i])
		sc.EntityTypes[i] = ty
		sc.EntityH[i] = hyperpb.MustBind[entityAccess](ty)
	}
	return sc
}

// HyperServer implements enterprise.v1.GatewayService directly on pooled
// hyperpb-rw messages with identical business logic to StdServer.
type HyperServer struct {
	Schema *HyperSchema
}

// NewHyperServer constructs a HyperServer using a compiled HyperSchema (if nil,
// compiles a fresh schema).
func NewHyperServer(schema *HyperSchema) *HyperServer {
	if schema == nil {
		schema = CompileHyperSchema()
	}
	return &HyperServer{Schema: schema}
}

// Register registers all 203 unary RPC methods of enterprise.v1.GatewayService
// on a standard google.golang.org/grpc server via pkg/hypergrpc.
func (s *HyperServer) Register(srv grpc.ServiceRegistrar) {
	methods := make([]hypergrpc.Method, 0, 3+pb.NumEntities)
	methods = append(methods,
		hypergrpc.Method{
			Name:    "EnrichLog",
			ReqType: s.Schema.LogRecordTy,
			Handler: s.EnrichLog,
		},
		hypergrpc.Method{
			Name:    "IngestOrderBatch",
			ReqType: s.Schema.OrderBatchTy,
			Handler: s.IngestOrderBatch,
		},
		hypergrpc.Method{
			Name:    "IngestTelemetry",
			ReqType: s.Schema.TelemetryFrameTy,
			Handler: s.IngestTelemetry,
		},
	)
	for i := 0; i < pb.NumEntities; i++ {
		idx := i
		methods = append(methods, hypergrpc.Method{
			Name:    pb.EntityMethodNames[idx],
			ReqType: s.Schema.EntityTypes[idx],
			Handler: func(ctx context.Context, shared *hyperpb.Shared, req *hyperpb.Message) (*hyperpb.Message, error) {
				return s.HandleEntity(ctx, idx, shared, req)
			},
		})
	}
	hypergrpc.RegisterService(srv, pb.GatewayServiceName, methods...)
}

// EnrichLog mutates the incoming LogRecord in place inside the pooled arena
// and returns it directly (zero heap allocations, single-pass backward marshal).
func (s *HyperServer) EnrichLog(_ context.Context, _ *hyperpb.Shared, req *hyperpb.Message) (*hyperpb.Message, error) {
	s.Schema.LogH.Service.Set(req, "checkout-api-v2")
	s.Schema.LogH.Fields.Set(req, "enriched_by", "edge-gateway-eu1")
	s.Schema.LogH.Fields.Set(req, "edge_pop", "fra-01")
	return req, nil
}

// IngestOrderBatch reads all 150 nested OrderRecords directly out of the
// incoming arena and aggregates regional totals straight into the response's
// arena-allocated SwissTable map (no Go map allocation).
func (s *HyperServer) IngestOrderBatch(_ context.Context, shared *hyperpb.Shared, req *hyperpb.Message) (*hyperpb.Message, error) {
	sc := s.Schema
	resp := shared.NewMessage(sc.OrderBatchSummaryTy)
	sc.SummaryH.BatchID.Set(resp, sc.BatchH.BatchID.Get(req))

	n := sc.BatchH.Orders.Len(req)
	var totalCents int64
	var itemCount int32
	for i := 0; i < n; i++ {
		ord := sc.BatchH.Orders.Get(req, i)
		cents := sc.OrderH.TotalCents.Get(ord)
		totalCents += cents
		itemCount += int32(sc.OrderH.Items.Len(ord))
		reg := sc.OrderH.Region.Get(ord)
		prev, _ := sc.SummaryH.CentsByRegion.Get(resp, reg)
		sc.SummaryH.CentsByRegion.Set(resp, reg, prev+cents)
	}

	sc.SummaryH.OrderCount.Set(resp, int32(n))
	sc.SummaryH.ItemCount.Set(resp, itemCount)
	sc.SummaryH.TotalCents.Set(resp, totalCents)
	return resp, nil
}

// IngestTelemetry uses hyperpb-rw's zero-copy Slice() view directly over the
// incoming packed double wire bytes when aligned/contiguous, falling back to
// indexed Get() otherwise.
func (s *HyperServer) IngestTelemetry(_ context.Context, shared *hyperpb.Shared, req *hyperpb.Message) (*hyperpb.Message, error) {
	sc := s.Schema
	resp := shared.NewMessage(sc.TelemetryAckTy)
	sc.AckH.DeviceID.Set(resp, sc.TelemetryH.DeviceID.Get(req))

	if vals, ok := sc.TelemetryH.Readings.Slice(req); ok {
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
		sc.AckH.SampleCount.Set(resp, int32(n))
		sc.AckH.MinReading.Set(resp, minVal)
		sc.AckH.MaxReading.Set(resp, maxVal)
		sc.AckH.AvgReading.Set(resp, sum/float64(n))
		return resp, nil
	}

	n := sc.TelemetryH.Readings.Len(req)
	if n == 0 {
		return resp, nil
	}
	minVal := math.Inf(1)
	maxVal := math.Inf(-1)
	var sum float64
	for i := 0; i < n; i++ {
		v := sc.TelemetryH.Readings.Get(req, i)
		if v < minVal {
			minVal = v
		}
		if v > maxVal {
			maxVal = v
		}
		sum += v
	}
	sc.AckH.SampleCount.Set(resp, int32(n))
	sc.AckH.MinReading.Set(resp, minVal)
	sc.AckH.MaxReading.Set(resp, maxVal)
	sc.AckH.AvgReading.Set(resp, sum/float64(n))
	return resp, nil
}

// HandleEntity enriches Entity000..Entity199 in place using its pre-bound
// Tier 3 handle table.
func (s *HyperServer) HandleEntity(_ context.Context, idx int, _ *hyperpb.Shared, req *hyperpb.Message) (*hyperpb.Message, error) {
	h := &s.Schema.EntityH[idx]
	ep := h.Endpoint.Get(req)
	h.Endpoint.Set(req, "/v2"+ep)
	h.Headers.Set(req, "gw_node", "eu-central-1")
	return req, nil
}
