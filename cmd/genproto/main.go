// Command genproto generates the large enterprise Protobuf schema
// (proto/enterprise.proto: rich domain messages + 200 distinct entity RPCs)
// and compiles gen/pb/{enterprise.pb.go, enterprise_vtproto.pb.go,
// enterprise_grpc.pb.go, fixtures.go}.
package main

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/pluginpb"
)

const numEntities = 200

func sp(s string) *string                                                                       { return &s }
func i32(v int32) *int32                                                                        { return &v }
func bp(b bool) *bool                                                                           { return &b }
func lbl(l descriptorpb.FieldDescriptorProto_Label) *descriptorpb.FieldDescriptorProto_Label    { return &l }
func typ(t descriptorpb.FieldDescriptorProto_Type) *descriptorpb.FieldDescriptorProto_Type      { return &t }

func field(name string, num int32, t descriptorpb.FieldDescriptorProto_Type, repeated bool, typeName string) *descriptorpb.FieldDescriptorProto {
	l := descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL
	if repeated {
		l = descriptorpb.FieldDescriptorProto_LABEL_REPEATED
	}
	f := &descriptorpb.FieldDescriptorProto{
		Name:     sp(name),
		Number:   i32(num),
		Label:    lbl(l),
		Type:     typ(t),
		JsonName: sp(toCamel(name)),
	}
	if typeName != "" {
		f.TypeName = sp(typeName)
	}
	return f
}

func toCamel(s string) string {
	parts := strings.Split(s, "_")
	for i := 1; i < len(parts); i++ {
		if len(parts[i]) > 0 {
			parts[i] = strings.ToUpper(parts[i][:1]) + parts[i][1:]
		}
	}
	return strings.Join(parts, "")
}

func mapEntry(name string) *descriptorpb.DescriptorProto {
	return &descriptorpb.DescriptorProto{
		Name:    sp(name),
		Options: &descriptorpb.MessageOptions{MapEntry: bp(true)},
		Field: []*descriptorpb.FieldDescriptorProto{
			field("key", 1, descriptorpb.FieldDescriptorProto_TYPE_STRING, false, ""),
			field("value", 2, descriptorpb.FieldDescriptorProto_TYPE_STRING, false, ""),
		},
	}
}

func mapEntryInt64(name string) *descriptorpb.DescriptorProto {
	return &descriptorpb.DescriptorProto{
		Name:    sp(name),
		Options: &descriptorpb.MessageOptions{MapEntry: bp(true)},
		Field: []*descriptorpb.FieldDescriptorProto{
			field("key", 1, descriptorpb.FieldDescriptorProto_TYPE_STRING, false, ""),
			field("value", 2, descriptorpb.FieldDescriptorProto_TYPE_INT64, false, ""),
		},
	}
}

func findTool(name string) string {
	if p, err := exec.LookPath(name); err == nil {
		return p
	}
	if out, err := exec.Command("go", "env", "GOPATH").Output(); err == nil {
		cand := filepath.Join(strings.TrimSpace(string(out)), "bin", name)
		if _, err := os.Stat(cand); err == nil {
			return cand
		}
	}
	panic(fmt.Sprintf("%s not found on PATH or in GOPATH/bin", name))
}

func buildDescriptor() *descriptorpb.FileDescriptorProto {
	fd := &descriptorpb.FileDescriptorProto{
		Name:    sp("enterprise.proto"),
		Package: sp("enterprise.v1"),
		Syntax:  sp("proto3"),
		Options: &descriptorpb.FileOptions{
			GoPackage: sp("github.com/tillknuesting/grpc-protobuf-perf-demo/gen/pb;pb"),
		},
	}

	// 1. LogRecord (EnrichLog RPC — ~2 KB structured log + 20-entry map)
	fd.MessageType = append(fd.MessageType, &descriptorpb.DescriptorProto{
		Name:       sp("LogRecord"),
		NestedType: []*descriptorpb.DescriptorProto{mapEntry("FieldsEntry")},
		Field: []*descriptorpb.FieldDescriptorProto{
			field("ts_unix_ms", 1, descriptorpb.FieldDescriptorProto_TYPE_INT64, false, ""),
			field("level", 2, descriptorpb.FieldDescriptorProto_TYPE_STRING, false, ""),
			field("service", 3, descriptorpb.FieldDescriptorProto_TYPE_STRING, false, ""),
			field("message", 4, descriptorpb.FieldDescriptorProto_TYPE_STRING, false, ""),
			field("trace_id", 5, descriptorpb.FieldDescriptorProto_TYPE_STRING, false, ""),
			field("stack", 6, descriptorpb.FieldDescriptorProto_TYPE_STRING, false, ""),
			field("fields", 7, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, true, ".enterprise.v1.LogRecord.FieldsEntry"),
			field("tags", 8, descriptorpb.FieldDescriptorProto_TYPE_STRING, true, ""),
		},
	})

	// 2. OrderBatch & OrderBatchSummary (~85 KB nested batch of 150 orders)
	fd.MessageType = append(fd.MessageType,
		&descriptorpb.DescriptorProto{
			Name: sp("Address"),
			Field: []*descriptorpb.FieldDescriptorProto{
				field("street", 1, descriptorpb.FieldDescriptorProto_TYPE_STRING, false, ""),
				field("city", 2, descriptorpb.FieldDescriptorProto_TYPE_STRING, false, ""),
				field("zip", 3, descriptorpb.FieldDescriptorProto_TYPE_STRING, false, ""),
				field("country", 4, descriptorpb.FieldDescriptorProto_TYPE_STRING, false, ""),
			},
		},
		&descriptorpb.DescriptorProto{
			Name: sp("Customer"),
			Field: []*descriptorpb.FieldDescriptorProto{
				field("id", 1, descriptorpb.FieldDescriptorProto_TYPE_UINT64, false, ""),
				field("name", 2, descriptorpb.FieldDescriptorProto_TYPE_STRING, false, ""),
				field("email", 3, descriptorpb.FieldDescriptorProto_TYPE_STRING, false, ""),
				field("address", 4, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, false, ".enterprise.v1.Address"),
				field("loyalty_tier", 5, descriptorpb.FieldDescriptorProto_TYPE_INT32, false, ""),
			},
		},
		&descriptorpb.DescriptorProto{
			Name: sp("LineItem"),
			Field: []*descriptorpb.FieldDescriptorProto{
				field("sku", 1, descriptorpb.FieldDescriptorProto_TYPE_STRING, false, ""),
				field("name", 2, descriptorpb.FieldDescriptorProto_TYPE_STRING, false, ""),
				field("quantity", 3, descriptorpb.FieldDescriptorProto_TYPE_INT32, false, ""),
				field("unit_price_cents", 4, descriptorpb.FieldDescriptorProto_TYPE_INT64, false, ""),
				field("discount_pct", 5, descriptorpb.FieldDescriptorProto_TYPE_DOUBLE, false, ""),
			},
		},
		&descriptorpb.DescriptorProto{
			Name:       sp("OrderRecord"),
			NestedType: []*descriptorpb.DescriptorProto{mapEntry("AttrsEntry")},
			Field: []*descriptorpb.FieldDescriptorProto{
				field("order_id", 1, descriptorpb.FieldDescriptorProto_TYPE_STRING, false, ""),
				field("created_unix_ms", 2, descriptorpb.FieldDescriptorProto_TYPE_INT64, false, ""),
				field("customer", 3, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, false, ".enterprise.v1.Customer"),
				field("items", 4, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, true, ".enterprise.v1.LineItem"),
				field("total_cents", 5, descriptorpb.FieldDescriptorProto_TYPE_INT64, false, ""),
				field("currency", 6, descriptorpb.FieldDescriptorProto_TYPE_STRING, false, ""),
				field("region", 7, descriptorpb.FieldDescriptorProto_TYPE_STRING, false, ""),
				field("attrs", 8, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, true, ".enterprise.v1.OrderRecord.AttrsEntry"),
				field("tags", 9, descriptorpb.FieldDescriptorProto_TYPE_STRING, true, ""),
			},
		},
		&descriptorpb.DescriptorProto{
			Name: sp("OrderBatch"),
			Field: []*descriptorpb.FieldDescriptorProto{
				field("batch_id", 1, descriptorpb.FieldDescriptorProto_TYPE_STRING, false, ""),
				field("orders", 2, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, true, ".enterprise.v1.OrderRecord"),
			},
		},
		&descriptorpb.DescriptorProto{
			Name:       sp("OrderBatchSummary"),
			NestedType: []*descriptorpb.DescriptorProto{mapEntryInt64("CentsByRegionEntry")},
			Field: []*descriptorpb.FieldDescriptorProto{
				field("batch_id", 1, descriptorpb.FieldDescriptorProto_TYPE_STRING, false, ""),
				field("order_count", 2, descriptorpb.FieldDescriptorProto_TYPE_INT32, false, ""),
				field("item_count", 3, descriptorpb.FieldDescriptorProto_TYPE_INT32, false, ""),
				field("total_cents", 4, descriptorpb.FieldDescriptorProto_TYPE_INT64, false, ""),
				field("cents_by_region", 5, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, true, ".enterprise.v1.OrderBatchSummary.CentsByRegionEntry"),
			},
		},
	)

	// 3. TelemetryFrame & TelemetryAck (~36 KB packed numeric time series)
	fd.MessageType = append(fd.MessageType,
		&descriptorpb.DescriptorProto{
			Name: sp("TelemetryFrame"),
			Field: []*descriptorpb.FieldDescriptorProto{
				field("device_id", 1, descriptorpb.FieldDescriptorProto_TYPE_STRING, false, ""),
				field("ts_unix_ms", 2, descriptorpb.FieldDescriptorProto_TYPE_INT64, false, ""),
				field("sample_rate_hz", 3, descriptorpb.FieldDescriptorProto_TYPE_INT32, false, ""),
				field("readings", 4, descriptorpb.FieldDescriptorProto_TYPE_DOUBLE, true, ""),
				field("timestamps_ms", 5, descriptorpb.FieldDescriptorProto_TYPE_INT64, true, ""),
				field("temperatures", 6, descriptorpb.FieldDescriptorProto_TYPE_FLOAT, true, ""),
			},
		},
		&descriptorpb.DescriptorProto{
			Name: sp("TelemetryAck"),
			Field: []*descriptorpb.FieldDescriptorProto{
				field("device_id", 1, descriptorpb.FieldDescriptorProto_TYPE_STRING, false, ""),
				field("sample_count", 2, descriptorpb.FieldDescriptorProto_TYPE_INT32, false, ""),
				field("min_reading", 3, descriptorpb.FieldDescriptorProto_TYPE_DOUBLE, false, ""),
				field("max_reading", 4, descriptorpb.FieldDescriptorProto_TYPE_DOUBLE, false, ""),
				field("avg_reading", 5, descriptorpb.FieldDescriptorProto_TYPE_DOUBLE, false, ""),
			},
		},
	)

	// 4. 200 Distinct Enterprise Entity Messages (simulating a large multi-domain microservice!)
	for i := 0; i < numEntities; i++ {
		name := fmt.Sprintf("Entity%03d", i)
		entryFull := fmt.Sprintf(".enterprise.v1.%s.HeadersEntry", name)
		fd.MessageType = append(fd.MessageType, &descriptorpb.DescriptorProto{
			Name:       sp(name),
			NestedType: []*descriptorpb.DescriptorProto{mapEntry("HeadersEntry")},
			Field: []*descriptorpb.FieldDescriptorProto{
				field("id", 1, descriptorpb.FieldDescriptorProto_TYPE_UINT64, false, ""),
				field("ts_ms", 2, descriptorpb.FieldDescriptorProto_TYPE_INT64, false, ""),
				field("tenant_id", 3, descriptorpb.FieldDescriptorProto_TYPE_UINT64, false, ""),
				field("status_code", 4, descriptorpb.FieldDescriptorProto_TYPE_INT32, false, ""),
				field("request_id", 5, descriptorpb.FieldDescriptorProto_TYPE_STRING, false, ""),
				field("endpoint", 6, descriptorpb.FieldDescriptorProto_TYPE_STRING, false, ""),
				field("user_agent", 7, descriptorpb.FieldDescriptorProto_TYPE_STRING, false, ""),
				field("is_internal", 8, descriptorpb.FieldDescriptorProto_TYPE_BOOL, false, ""),
				field("latency_ms", 9, descriptorpb.FieldDescriptorProto_TYPE_DOUBLE, false, ""),
				field("headers", 10, descriptorpb.FieldDescriptorProto_TYPE_MESSAGE, true, entryFull),
				field("labels", 11, descriptorpb.FieldDescriptorProto_TYPE_STRING, true, ""),
				field("region", 12+int32(i%4), descriptorpb.FieldDescriptorProto_TYPE_STRING, false, ""),
			},
		})
	}

	svcMethods := []*descriptorpb.MethodDescriptorProto{
		{Name: sp("EnrichLog"), InputType: sp(".enterprise.v1.LogRecord"), OutputType: sp(".enterprise.v1.LogRecord")},
		{Name: sp("IngestOrderBatch"), InputType: sp(".enterprise.v1.OrderBatch"), OutputType: sp(".enterprise.v1.OrderBatchSummary")},
		{Name: sp("IngestTelemetry"), InputType: sp(".enterprise.v1.TelemetryFrame"), OutputType: sp(".enterprise.v1.TelemetryAck")},
	}
	for i := 0; i < numEntities; i++ {
		tname := fmt.Sprintf(".enterprise.v1.Entity%03d", i)
		svcMethods = append(svcMethods, &descriptorpb.MethodDescriptorProto{
			Name:       sp(fmt.Sprintf("HandleEntity%03d", i)),
			InputType:  sp(tname),
			OutputType: sp(tname),
		})
	}
	fd.Service = []*descriptorpb.ServiceDescriptorProto{
		{Name: sp("GatewayService"), Method: svcMethods},
	}

	return fd
}

func runPlugin(pluginPath, param string, fd *descriptorpb.FileDescriptorProto, outDir string) {
	req := &pluginpb.CodeGeneratorRequest{
		FileToGenerate: []string{fd.GetName()},
		Parameter:      sp(param),
		ProtoFile:      []*descriptorpb.FileDescriptorProto{fd},
	}
	in, err := proto.Marshal(req)
	if err != nil {
		panic(err)
	}
	cmd := exec.Command(pluginPath)
	cmd.Stdin = bytes.NewReader(in)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		fmt.Fprintf(os.Stderr, "%s stderr: %s\n", pluginPath, stderr.String())
		panic(err)
	}
	var resp pluginpb.CodeGeneratorResponse
	if err := proto.Unmarshal(stdout.Bytes(), &resp); err != nil {
		panic(err)
	}
	if resp.Error != nil {
		panic(*resp.Error)
	}
	for _, f := range resp.File {
		dst := filepath.Join(outDir, filepath.Base(f.GetName()))
		if err := os.WriteFile(dst, []byte(f.GetContent()), 0o644); err != nil {
			panic(err)
		}
		fmt.Printf("wrote %s (%d bytes)\n", dst, len(f.GetContent()))
	}
}

func writeProtoFile(path string) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		panic(err)
	}
	var b bytes.Buffer
	b.WriteString(`// Code generated by cmd/genproto. Large enterprise gRPC schema:
// 3 domain RPCs (EnrichLog, IngestOrderBatch, IngestTelemetry) + 200 distinct
// typed Entity RPCs (HandleEntity000..HandleEntity199) to exercise real-world
// microservice binary footprint and L1i/L2 cache pressure.

syntax = "proto3";

package enterprise.v1;

option go_package = "github.com/tillknuesting/grpc-protobuf-perf-demo/gen/pb;pb";

message LogRecord {
  int64 ts_unix_ms = 1;
  string level = 2;
  string service = 3;
  string message = 4;
  string trace_id = 5;
  string stack = 6;
  map<string, string> fields = 7;
  repeated string tags = 8;
}

message Address {
  string street = 1;
  string city = 2;
  string zip = 3;
  string country = 4;
}

message Customer {
  uint64 id = 1;
  string name = 2;
  string email = 3;
  Address address = 4;
  int32 loyalty_tier = 5;
}

message LineItem {
  string sku = 1;
  string name = 2;
  int32 quantity = 3;
  int64 unit_price_cents = 4;
  double discount_pct = 5;
}

message OrderRecord {
  string order_id = 1;
  int64 created_unix_ms = 2;
  Customer customer = 3;
  repeated LineItem items = 4;
  int64 total_cents = 5;
  string currency = 6;
  string region = 7;
  map<string, string> attrs = 8;
  repeated string tags = 9;
}

message OrderBatch {
  string batch_id = 1;
  repeated OrderRecord orders = 2;
}

message OrderBatchSummary {
  string batch_id = 1;
  int32 order_count = 2;
  int32 item_count = 3;
  int64 total_cents = 4;
  map<string, int64> cents_by_region = 5;
}

message TelemetryFrame {
  string device_id = 1;
  int64 ts_unix_ms = 2;
  int32 sample_rate_hz = 3;
  repeated double readings = 4;
  repeated int64 timestamps_ms = 5;
  repeated float temperatures = 6;
}

message TelemetryAck {
  string device_id = 1;
  int32 sample_count = 2;
  double min_reading = 3;
  double max_reading = 4;
  double avg_reading = 5;
}

`)
	for i := 0; i < numEntities; i++ {
		fmt.Fprintf(&b, `message Entity%03d {
  uint64 id = 1;
  int64 ts_ms = 2;
  uint64 tenant_id = 3;
  int32 status_code = 4;
  string request_id = 5;
  string endpoint = 6;
  string user_agent = 7;
  bool is_internal = 8;
  double latency_ms = 9;
  map<string, string> headers = 10;
  repeated string labels = 11;
  string region = %d;
}

`, i, 12+i%4)
	}

	b.WriteString("service GatewayService {\n")
	b.WriteString("  rpc EnrichLog(LogRecord) returns (LogRecord);\n")
	b.WriteString("  rpc IngestOrderBatch(OrderBatch) returns (OrderBatchSummary);\n")
	b.WriteString("  rpc IngestTelemetry(TelemetryFrame) returns (TelemetryAck);\n")
	for i := 0; i < numEntities; i++ {
		fmt.Fprintf(&b, "  rpc HandleEntity%03d(Entity%03d) returns (Entity%03d);\n", i, i, i)
	}
	b.WriteString("}\n")

	if err := os.WriteFile(path, b.Bytes(), 0o644); err != nil {
		panic(err)
	}
	fmt.Printf("wrote %s (%d bytes)\n", path, b.Len())
}

func writeGRPCFile(outDir string) {
	var b bytes.Buffer
	b.WriteString(`// Code generated by cmd/genproto. Standard google.golang.org/grpc service stubs.
package pb

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

const GatewayServiceName = "enterprise.v1.GatewayService"

const (
	MethodEnrichLog        = "/enterprise.v1.GatewayService/EnrichLog"
	MethodIngestOrderBatch = "/enterprise.v1.GatewayService/IngestOrderBatch"
	MethodIngestTelemetry  = "/enterprise.v1.GatewayService/IngestTelemetry"
)

type VTMessage interface {
	proto.Message
	MarshalVT() ([]byte, error)
	MarshalToSizedBufferVT([]byte) (int, error)
	UnmarshalVT([]byte) error
	SizeVT() int
}

type GatewayServiceClient interface {
	EnrichLog(ctx context.Context, in *LogRecord, opts ...grpc.CallOption) (*LogRecord, error)
	IngestOrderBatch(ctx context.Context, in *OrderBatch, opts ...grpc.CallOption) (*OrderBatchSummary, error)
	IngestTelemetry(ctx context.Context, in *TelemetryFrame, opts ...grpc.CallOption) (*TelemetryAck, error)
	HandleEntityByIndex(ctx context.Context, idx int, in proto.Message, opts ...grpc.CallOption) (proto.Message, error)
}

type gatewayServiceClient struct {
	cc grpc.ClientConnInterface
}

func NewGatewayServiceClient(cc grpc.ClientConnInterface) GatewayServiceClient {
	return &gatewayServiceClient{cc: cc}
}

func (c *gatewayServiceClient) EnrichLog(ctx context.Context, in *LogRecord, opts ...grpc.CallOption) (*LogRecord, error) {
	out := new(LogRecord)
	if err := c.cc.Invoke(ctx, MethodEnrichLog, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *gatewayServiceClient) IngestOrderBatch(ctx context.Context, in *OrderBatch, opts ...grpc.CallOption) (*OrderBatchSummary, error) {
	out := new(OrderBatchSummary)
	if err := c.cc.Invoke(ctx, MethodIngestOrderBatch, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *gatewayServiceClient) IngestTelemetry(ctx context.Context, in *TelemetryFrame, opts ...grpc.CallOption) (*TelemetryAck, error) {
	out := new(TelemetryAck)
	if err := c.cc.Invoke(ctx, MethodIngestTelemetry, in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

func (c *gatewayServiceClient) HandleEntityByIndex(ctx context.Context, idx int, in proto.Message, opts ...grpc.CallOption) (proto.Message, error) {
	out := EntityFactories[idx]()
	if err := c.cc.Invoke(ctx, EntityMethodPaths[idx], in, out, opts...); err != nil {
		return nil, err
	}
	return out, nil
}

type GatewayServiceServer interface {
	EnrichLog(context.Context, *LogRecord) (*LogRecord, error)
	IngestOrderBatch(context.Context, *OrderBatch) (*OrderBatchSummary, error)
	IngestTelemetry(context.Context, *TelemetryFrame) (*TelemetryAck, error)
	HandleEntity(ctx context.Context, idx int, in proto.Message) (proto.Message, error)
}

func RegisterGatewayServiceServer(s grpc.ServiceRegistrar, srv GatewayServiceServer) {
	s.RegisterService(&GatewayService_ServiceDesc, srv)
}

func _GatewayService_EnrichLog_Handler(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	in := new(LogRecord)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(GatewayServiceServer).EnrichLog(ctx, in)
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: MethodEnrichLog}
	handler := func(ctx context.Context, req any) (any, error) {
		return srv.(GatewayServiceServer).EnrichLog(ctx, req.(*LogRecord))
	}
	return interceptor(ctx, in, info, handler)
}

func _GatewayService_IngestOrderBatch_Handler(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	in := new(OrderBatch)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(GatewayServiceServer).IngestOrderBatch(ctx, in)
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: MethodIngestOrderBatch}
	handler := func(ctx context.Context, req any) (any, error) {
		return srv.(GatewayServiceServer).IngestOrderBatch(ctx, req.(*OrderBatch))
	}
	return interceptor(ctx, in, info, handler)
}

func _GatewayService_IngestTelemetry_Handler(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	in := new(TelemetryFrame)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(GatewayServiceServer).IngestTelemetry(ctx, in)
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: MethodIngestTelemetry}
	handler := func(ctx context.Context, req any) (any, error) {
		return srv.(GatewayServiceServer).IngestTelemetry(ctx, req.(*TelemetryFrame))
	}
	return interceptor(ctx, in, info, handler)
}

func makeEntityHandler(idx int) grpc.MethodHandler {
	return func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
		in := EntityFactories[idx]()
		if err := dec(in); err != nil {
			return nil, err
		}
		if interceptor == nil {
			return srv.(GatewayServiceServer).HandleEntity(ctx, idx, in)
		}
		info := &grpc.UnaryServerInfo{Server: srv, FullMethod: EntityMethodPaths[idx]}
		handler := func(ctx context.Context, req any) (any, error) {
			return srv.(GatewayServiceServer).HandleEntity(ctx, idx, req.(proto.Message))
		}
		return interceptor(ctx, in, info, handler)
	}
}

var GatewayService_ServiceDesc = func() grpc.ServiceDesc {
	methods := make([]grpc.MethodDesc, 0, 3+NumEntities)
	methods = append(methods,
		grpc.MethodDesc{MethodName: "EnrichLog", Handler: _GatewayService_EnrichLog_Handler},
		grpc.MethodDesc{MethodName: "IngestOrderBatch", Handler: _GatewayService_IngestOrderBatch_Handler},
		grpc.MethodDesc{MethodName: "IngestTelemetry", Handler: _GatewayService_IngestTelemetry_Handler},
	)
	for i := 0; i < NumEntities; i++ {
		methods = append(methods, grpc.MethodDesc{
			MethodName: EntityMethodNames[i],
			Handler:    makeEntityHandler(i),
		})
	}
	return grpc.ServiceDesc{
		ServiceName: GatewayServiceName,
		HandlerType: (*GatewayServiceServer)(nil),
		Methods:     methods,
		Metadata:    "enterprise.proto",
	}
}()
`)

	dst := filepath.Join(outDir, "enterprise_grpc.pb.go")
	if err := os.WriteFile(dst, b.Bytes(), 0o644); err != nil {
		panic(err)
	}
	fmt.Printf("wrote %s (%d bytes)\n", dst, b.Len())
}

func writeFixturesFile(outDir string) {
	var b bytes.Buffer
	fmt.Fprintf(&b, `// Code generated by cmd/genproto. Deterministic payloads & 200-entity registry.
package pb

import (
	"fmt"
	"math"
	"math/rand"
	"strings"

	"google.golang.org/protobuf/reflect/protoreflect"
)

const NumEntities = %d

var EntityMethodNames = [NumEntities]string{
`, numEntities)
	for i := 0; i < numEntities; i++ {
		fmt.Fprintf(&b, "\t\"HandleEntity%03d\",\n", i)
	}
	b.WriteString("}\n\nvar EntityMethodPaths = [NumEntities]string{\n")
	for i := 0; i < numEntities; i++ {
		fmt.Fprintf(&b, "\t\"/enterprise.v1.GatewayService/HandleEntity%03d\",\n", i)
	}
	b.WriteString("}\n\nvar EntityFactories = [NumEntities]func() VTMessage{\n")
	for i := 0; i < numEntities; i++ {
		fmt.Fprintf(&b, "\tfunc() VTMessage { return &Entity%03d{} },\n", i)
	}
	b.WriteString("}\n\nvar EntityDescriptors [NumEntities]protoreflect.MessageDescriptor\n\nfunc init() {\n\tfile_enterprise_proto_init()\n\tfor i := 0; i < NumEntities; i++ {\n\t\tEntityDescriptors[i] = EntityFactories[i]().ProtoReflect().Descriptor()\n\t}\n}\n\n// EnrichEntityStruct mutates an EntityNNN Go struct in-place (used by std/vt/protobuf-fast servers).\n")
	b.WriteString("func EnrichEntityStruct(idx int, msg any) {\n\tswitch idx {\n")
	for i := 0; i < numEntities; i++ {
		fmt.Fprintf(&b, "\tcase %d:\n\t\tm := msg.(*Entity%03d)\n\t\tm.Endpoint = \"/v2\" + m.Endpoint\n\t\tif m.Headers == nil {\n\t\t\tm.Headers = make(map[string]string, 4)\n\t\t}\n\t\tm.Headers[\"gw_node\"] = \"eu-central-1\"\n", i, i)
	}
	b.WriteString("\t}\n}\n\n")

	b.WriteString("func SampleEntities() [NumEntities]VTMessage {\n\treturn [NumEntities]VTMessage{\n")
	for i := 0; i < numEntities; i++ {
		fmt.Fprintf(&b, "\t\t&Entity%03d{Id: %d, TsMs: 1735689600%03d, TenantId: %d, StatusCode: %d, RequestId: \"req-9f8e7d6c-%03d\", Endpoint: \"/api/entity-%03d/sync\", UserAgent: \"enterprise-sdk/2.4.1\", IsInternal: %v, LatencyMs: 14.5, Headers: map[string]string{\"env\": \"prod\", \"region\": \"eu-central-1\", \"tier\": \"gold\"}, Labels: []string{\"grpc\", \"v2\", \"prod\"}, Region: \"eu-west-%d\"},\n",
			i, 10000+i, i, 90000+i, 200+i%5, i, i, i%2 == 0, 1+i%3)
	}
	b.WriteString("\t}\n}\n\n")

	b.WriteString(`func SampleLogRecord() *LogRecord {
	r := rand.New(rand.NewSource(5))
	words := []string{"alpha", "bravo", "cache", "delta", "encode", "format", "golang", "grpc", "index", "kafka", "latency", "marshal", "network", "order", "proto", "query", "rpc", "schema", "trace"}
	pick := func() string { return words[r.Intn(len(words))] }
	fields := make(map[string]string, 20)
	for i := 0; i < 20; i++ {
		fields[fmt.Sprintf("field_%02d_%s", i, pick())] = pick() + " " + pick() + " " + pick()
	}
	var stack strings.Builder
	for i := 0; i < 8; i++ {
		fmt.Fprintf(&stack, "goroutine 1 [running]:\nmain.%s(0x%08x)\n\t/app/internal/%s/handler.go:%d +0x%x\n",
			pick(), r.Uint32(), pick(), 10+r.Intn(400), r.Intn(0xfff))
	}
	return &LogRecord{
		TsUnixMs: 1735689600123,
		Level:    "error",
		Service:  "checkout-api",
		Message:  "failed to process order after 3 retries: upstream timeout on payment-gateway",
		TraceId:  "4bf92f3577b34da6a3ce929d0e0e4736",
		Stack:    stack.String(),
		Fields:   fields,
		Tags:     []string{"prod", "eu-west-1", "v1.42.0", "canary"},
	}
}

func SampleOrderBatch(count int) *OrderBatch {
	r := rand.New(rand.NewSource(2))
	regions := []string{"eu-west", "eu-central", "us-east", "ap-south"}
	cities := []string{"Berlin", "Munich", "Hamburg", "Vienna", "Zurich"}
	products := []string{"Widget Pro", "Gadget X", "USB-C Cable 2m", "Mechanical Keyboard", "27in Monitor"}
	orders := make([]*OrderRecord, count)
	for i := 0; i < count; i++ {
		items := []*LineItem{
			{Sku: fmt.Sprintf("SKU-%05d", i*2+1), Name: products[r.Intn(len(products))], Quantity: int32(1 + i%3), UnitPriceCents: int64(1999 + (i%10)*500), DiscountPct: 5.0},
			{Sku: fmt.Sprintf("SKU-%05d", i*2+2), Name: products[r.Intn(len(products))], Quantity: int32(1 + i%2), UnitPriceCents: int64(4999 + (i%7)*300), DiscountPct: 0.0},
		}
		var total int64
		for _, it := range items {
			total += it.UnitPriceCents * int64(it.Quantity)
		}
		reg := regions[i%len(regions)]
		orders[i] = &OrderRecord{
			OrderId:       fmt.Sprintf("ord_%06d", i+1),
			CreatedUnixMs: 1735689600000 + int64(i)*1000,
			Customer: &Customer{
				Id:    uint64(10000 + i),
				Name:  fmt.Sprintf("Customer %d", i),
				Email: fmt.Sprintf("cust%d@example.com", i),
				Address: &Address{
					Street:  fmt.Sprintf("%d Main Street", 10+i%200),
					City:    cities[i%len(cities)],
					Zip:     fmt.Sprintf("%05d", 10000+i),
					Country: "DE",
				},
				LoyaltyTier: int32(i % 4),
			},
			Items:      items,
			TotalCents: total,
			Currency:   "EUR",
			Region:     reg,
			Attrs: map[string]string{
				"source":    "web",
				"channel":   "organic",
				"warehouse": reg + "-1",
				"priority":  "normal",
			},
			Tags: []string{"web", reg, "v2"},
		}
	}
	return &OrderBatch{
		BatchId: fmt.Sprintf("batch-%d-orders", count),
		Orders:  orders,
	}
}

func SampleTelemetryFrame(points int) *TelemetryFrame {
	r := rand.New(rand.NewSource(4))
	tf := &TelemetryFrame{
		DeviceId:     "sensor-a1b2c3d4e5f6",
		TsUnixMs:     1735689600000,
		SampleRateHz: 100,
		Readings:     make([]double, points),
		TimestampsMs: make([]int64, points),
		Temperatures: make([]float32, points),
	}
	for i := 0; i < points; i++ {
		tf.Readings[i] = math.Round((20+10*math.Sin(float64(i)/50)+r.Float64())*1000) / 1000
		tf.TimestampsMs[i] = 1735689600000 + int64(i)*10
		tf.Temperatures[i] = float32(math.Round((18+r.Float64()*8)*10) / 10)
	}
	return tf
}
`)

	// Fix Go type typo: float64 instead of double in SampleTelemetryFrame
	content := strings.ReplaceAll(b.String(), "make([]double, points)", "make([]float64, points)")
	dst := filepath.Join(outDir, "fixtures.go")
	if err := os.WriteFile(dst, []byte(content), 0o644); err != nil {
		panic(err)
	}
	fmt.Printf("wrote %s (%d bytes)\n", dst, len(content))
}

func writeHyperGenEntityHelpers() {
	var b bytes.Buffer
	b.WriteString(`// Code generated by cmd/genproto. Implements HandleEntity000..HandleEntity199
// on *HyperGenServer using the typed wrappers generated by protoc-gen-go-hyperpb.
package service

import (
	"context"

	"github.com/tillknuesting/grpc-protobuf-perf-demo/gen/hpb"
)

`)
	for i := 0; i < numEntities; i++ {
		fmt.Fprintf(&b, `func (s *HyperGenServer) HandleEntity%03d(_ context.Context, req *hpb.Entity%03d) (*hpb.Entity%03d, error) {
	req.SetEndpoint("/v2" + req.GetEndpoint())
	req.SetHeaders("gw_node", "eu-central-1")
	return req, nil
}
`, i, i, i)
	}
	dst := filepath.Join("internal", "service", "hypergen_entities_gen.go")
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		panic(err)
	}
	if err := os.WriteFile(dst, b.Bytes(), 0o644); err != nil {
		panic(err)
	}
	fmt.Printf("wrote %s (%d bytes)\n", dst, b.Len())

	// Also emit a small indexed dispatch table in gen/hpb for benchmark cycling across all 200 typed client RPCs.
	var c bytes.Buffer
	c.WriteString(`// Code generated by cmd/genproto. Indexed entity client/type helpers for gen/hpb.
package hpb

import (
	"context"

	"buf.build/go/hyperpb"
	"google.golang.org/grpc"
)

// EntityHyperTypes returns all 200 compiled EntityNNN *hyperpb.MessageTypes.
func EntityHyperTypes() [200]*hyperpb.MessageType {
	InitHyperFile_enterprise_proto()
	return [200]*hyperpb.MessageType{
`)
	for i := 0; i < numEntities; i++ {
		fmt.Fprintf(&c, "\t\tEntity%03dHyperType(),\n", i)
	}
	c.WriteString(`	}
}

// HandleEntityByIndex calls the typed GatewayServiceClient.HandleEntityNNN method by index.
func HandleEntityByIndex(ctx context.Context, cli GatewayServiceClient, idx int, raw *hyperpb.Message, opts ...grpc.CallOption) (*hyperpb.Message, error) {
	switch idx {
`)
	for i := 0; i < numEntities; i++ {
		fmt.Fprintf(&c, "\tcase %d:\n\t\tresp, err := cli.HandleEntity%03d(ctx, Entity%03dFromRaw(raw), opts...)\n\t\tif err != nil { return nil, err }\n\t\treturn resp.HyperMessage(), nil\n", i, i, i)
	}
	c.WriteString(`	default:
		panic("invalid entity index")
	}
}
`)
	cdst := filepath.Join("gen", "hpb", "entity_helpers.go")
	if err := os.WriteFile(cdst, c.Bytes(), 0o644); err != nil {
		panic(err)
	}
	fmt.Printf("wrote %s (%d bytes)\n", cdst, c.Len())
}

func main() {
	outDir := filepath.Join("gen", "pb")
	hpbDir := filepath.Join("gen", "hpb")
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		panic(err)
	}
	if err := os.MkdirAll(hpbDir, 0o755); err != nil {
		panic(err)
	}
	fd := buildDescriptor()
	writeProtoFile(filepath.Join("proto", "enterprise.proto"))
	runPlugin(findTool("protoc-gen-go"), "paths=source_relative", fd, outDir)
	runPlugin(findTool("protoc-gen-go-vtproto"), "paths=source_relative,features=marshal+unmarshal+size", fd, outDir)
	writeGRPCFile(outDir)
	writeFixturesFile(outDir)

	// Generate thin Opaque-style hyperpb wrappers + gRPC stubs into gen/hpb.
	fdHpb := proto.Clone(fd).(*descriptorpb.FileDescriptorProto)
	fdHpb.Options = &descriptorpb.FileOptions{
		GoPackage: sp("github.com/tillknuesting/grpc-protobuf-perf-demo/gen/hpb;hpb"),
	}
	runPlugin(findTool("protoc-gen-go-hyperpb"), "paths=source_relative,grpc=true", fdHpb, hpbDir)
	writeHyperGenEntityHelpers()
}
