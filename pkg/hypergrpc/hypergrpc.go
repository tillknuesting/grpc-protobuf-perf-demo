// Package hypergrpc integrates tillknuesting/hyperpb-go (hyperpb-rw) with
// standard google.golang.org/grpc servers and clients via encoding.CodecV2.
//
// Wire compatibility:
//   - Codec.Name() is "proto", so any standard gRPC client (Go, Java, Python,
//     Rust, grpcurl) can call a hyperpb-rw gRPC server with zero client changes.
//   - Non-hyperpb messages automatically fall back to google.golang.org/protobuf,
//     so standard gRPC services (e.g. health checks, reflection) can coexist on
//     the same grpc.Server.
//
// Memory & lifetime model:
//   - Each unary RPC borrows a pooled *hyperpb.Shared arena via sync.Pool.
//   - Codec.Unmarshal takes a reference-counted mem.Buffer handle from gRPC's
//     incoming mem.BufferSlice (zero-copy for single-frame payloads) and runs
//     req.Unmarshal(buf, hyperpb.WithAllowAlias(true)).
//   - The handler reads/mutates req (or builds a new response in the same
//     *hyperpb.Shared) using Tier 3 hyperpb.MustBind[S] handles.
//   - Immediately after Codec.Marshal encodes the response into a pooled
//     outgoing mem.Buffer via MarshalAppend (single backward pass, no Size()
//     walk), the incoming mem.Buffer reference is freed, shared.Free() resets
//     the arena, and the callState returns to the sync.Pool.
package hypergrpc

import (
	"context"
	"fmt"
	"sync"

	"buf.build/go/hyperpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/mem"
	"google.golang.org/protobuf/proto"
)

// Name matches the default gRPC protobuf content-subtype ("proto").
const Name = "proto"

const (
	initOutBufCap = 4096
	maxOutBufCap  = 256 * 1024
)

// slicePool implements mem.BufferPool using a sync.Pool of *[]byte so
// hyperpb.Message.MarshalAppend can write directly into a reusable buffer
// without a separate Size() pass.
type slicePool struct {
	pool sync.Pool
}

func (p *slicePool) Get(length int) *[]byte {
	if v := p.pool.Get(); v != nil {
		bp := v.(*[]byte)
		if cap(*bp) >= length {
			*bp = (*bp)[:length]
			return bp
		}
		p.pool.Put(bp)
	}
	c := initOutBufCap
	if length > c {
		c = length
	}
	b := make([]byte, length, c)
	return &b
}

func (p *slicePool) Put(bp *[]byte) {
	if bp == nil || cap(*bp) > maxOutBufCap {
		return
	}
	*bp = (*bp)[:0]
	p.pool.Put(bp)
}

var _ mem.BufferPool = (*slicePool)(nil)

type respArenaKey struct{}

// arenaContext embeds context.Context directly inside callState so pooled-arena
// handlers can look up hypergrpc.RespArena(ctx) with zero heap allocations.
type arenaContext struct {
	context.Context
	arena *hyperpb.Shared
}

func (c *arenaContext) Value(key any) any {
	if _, ok := key.(respArenaKey); ok {
		return c.arena
	}
	return c.Context.Value(key)
}

// RespArena returns the pooled response *hyperpb.Shared arena attached to ctx
// when a service is registered in pooled-arena mode, or nil in GC-safe mode
// (or outside gRPC). Passing the result directly to generated constructors
// like hpb.NewOrderBatchSummaryIn(hypergrpc.RespArena(ctx)) lets the exact
// same handler run in both 100% GC-safe mode and 0-alloc pooled mode.
func RespArena(ctx context.Context) *hyperpb.Shared {
	if ctx == nil {
		return nil
	}
	if a, ok := ctx.Value(respArenaKey{}).(*hyperpb.Shared); ok {
		return a
	}
	return nil
}

// callState holds the pooled per-RPC *hyperpb.Shared arenas (separate for
// request and response since distinct compiled MessageTypes own distinct
// hyperpb Libraries) and the pinned incoming mem.Buffer reference for
// zero-copy WithAllowAlias(true) decoding.
type callState struct {
	reqShared  hyperpb.Shared
	respShared hyperpb.Shared
	ctx        arenaContext
	req        *hyperpb.Message
	resp       *hyperpb.Message
	reqBuf     mem.Buffer
	pool       *sync.Pool
}

func (cs *callState) release() {
	if cs.reqBuf != nil {
		cs.reqBuf.Free()
		cs.reqBuf = nil
	}
	cs.ctx.Context = nil
	cs.ctx.arena = nil
	cs.req = nil
	cs.resp = nil
	cs.reqShared.Free()
	cs.respShared.Free()
	cs.pool.Put(cs)
}

// clientRespTarget wraps a client-side response *hyperpb.Message so
// Codec.Unmarshal can retain the zero-copy incoming mem.Buffer until the
// caller's callback returns.
type clientRespTarget struct {
	msg *hyperpb.Message
	buf mem.Buffer
}

// Codec implements google.golang.org/grpc/encoding.CodecV2 for hyperpb-rw,
// falling back to google.golang.org/protobuf for standard proto.Message types.
type Codec struct {
	inPool  mem.BufferPool
	outPool slicePool
}

// NewCodec creates a reusable hyperpb-rw CodecV2 suitable for passing to
// grpc.ForceServerCodecV2 and/or grpc.ForceCodecV2.
func NewCodec() *Codec {
	return &Codec{inPool: mem.DefaultBufferPool()}
}

func (c *Codec) Name() string { return Name }

func (c *Codec) marshalHyper(msg *hyperpb.Message) (mem.BufferSlice, error) {
	if msg == nil {
		return mem.BufferSlice{mem.SliceBuffer(nil)}, nil
	}
	bp := c.outPool.Get(0)
	out, err := msg.MarshalAppend((*bp)[:0])
	if err != nil {
		c.outPool.Put(bp)
		return nil, err
	}
	if len(out) == 0 {
		c.outPool.Put(bp)
		return mem.BufferSlice{mem.SliceBuffer(nil)}, nil
	}
	*bp = out
	return mem.BufferSlice{mem.NewBuffer(bp, &c.outPool)}, nil
}

func (c *Codec) Marshal(v any) (mem.BufferSlice, error) {
	switch x := v.(type) {
	case *callState:
		defer x.release()
		return c.marshalHyper(x.resp)
	case *hyperpb.Message:
		return c.marshalHyper(x)
	case hyperpb.Wrapper:
		return c.marshalHyper(x.HyperMessage())
	case proto.Message:
		size := proto.Size(x)
		opts := proto.MarshalOptions{UseCachedSize: true}
		if mem.IsBelowBufferPoolingThreshold(size) {
			b, err := opts.Marshal(x)
			if err != nil {
				return nil, err
			}
			return mem.BufferSlice{mem.SliceBuffer(b)}, nil
		}
		bp := c.inPool.Get(size)
		out, err := opts.MarshalAppend((*bp)[:0], x)
		if err != nil {
			c.inPool.Put(bp)
			return nil, err
		}
		*bp = out
		return mem.BufferSlice{mem.NewBuffer(bp, c.inPool)}, nil
	default:
		return nil, fmt.Errorf("hypergrpc: cannot marshal %T", v)
	}
}

func (c *Codec) Unmarshal(data mem.BufferSlice, v any) error {
	switch x := v.(type) {
	case *callState:
		buf := data.MaterializeToBuffer(c.inPool)
		raw := buf.ReadOnlyData()
		alias := allowZeroCopyAlias || cap(raw)-len(raw) >= 9
		if err := x.req.Unmarshal(raw, hyperpb.WithAllowAlias(alias)); err != nil {
			buf.Free()
			return err
		}
		x.reqBuf = buf
		return nil
	case *clientRespTarget:
		buf := data.MaterializeToBuffer(c.inPool)
		raw := buf.ReadOnlyData()
		alias := allowZeroCopyAlias || cap(raw)-len(raw) >= 9
		if err := x.msg.Unmarshal(raw, hyperpb.WithAllowAlias(alias)); err != nil {
			buf.Free()
			return err
		}
		x.buf = buf
		return nil
	case *hyperpb.Message:
		// Standalone *hyperpb.Message has no lifetime wrapper, so disable
		// aliasing to guarantee safety after data is freed by gRPC.
		buf := data.MaterializeToBuffer(c.inPool)
		defer buf.Free()
		return x.Unmarshal(buf.ReadOnlyData())
	case hyperpb.Wrapper:
		// Generated GC-safe wrapper (e.g. *hpb.LogRecord): owns its own
		// GC-managed arena, so disable aliasing for 100% retention safety.
		buf := data.MaterializeToBuffer(c.inPool)
		defer buf.Free()
		return x.HyperMessage().Unmarshal(buf.ReadOnlyData())
	case proto.Message:
		buf := data.MaterializeToBuffer(c.inPool)
		defer buf.Free()
		return proto.Unmarshal(buf.ReadOnlyData(), x)
	default:
		return fmt.Errorf("hypergrpc: cannot unmarshal into %T", v)
	}
}

var _ encoding.CodecV2 = (*Codec)(nil)

// HandlerFunc is a server-side unary RPC handler operating directly on pooled
// hyperpb-rw messages. The returned *hyperpb.Message may be req mutated in
// place or a newly allocated message from shared.NewMessage(respTy).
//
// Do not retain references to req, resp, or strings sliced from req after
// returning from HandlerFunc; the pooled arena and incoming frame buffer are
// reclaimed as soon as gRPC finishes marshaling the response.
type HandlerFunc func(ctx context.Context, shared *hyperpb.Shared, req *hyperpb.Message) (*hyperpb.Message, error)

// Method describes a single unary gRPC method backed by hyperpb-rw.
type Method struct {
	Name    string
	ReqType *hyperpb.MessageType
	Handler HandlerFunc
}

type serviceOwner struct {
	statePool sync.Pool
}

func newServiceOwner() *serviceOwner {
	o := &serviceOwner{}
	o.statePool.New = func() any {
		return &callState{
			pool: &o.statePool,
		}
	}
	return o
}

func (o *serviceOwner) makeMethodHandler(fullMethod string, reqTy *hyperpb.MessageType, fn HandlerFunc) grpc.MethodHandler {
	return func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
		cs := o.statePool.Get().(*callState)
		handedOff := false
		defer func() {
			if !handedOff {
				cs.release()
			}
		}()

		cs.req = cs.reqShared.NewMessage(reqTy)
		if err := dec(cs); err != nil {
			return nil, err
		}

		cs.ctx.Context = ctx
		cs.ctx.arena = &cs.respShared

		if interceptor == nil {
			resp, err := fn(&cs.ctx, &cs.respShared, cs.req)
			if err != nil {
				return nil, err
			}
			cs.resp = resp
			handedOff = true
			return cs, nil
		}

		info := &grpc.UnaryServerInfo{
			Server:     srv,
			FullMethod: fullMethod,
		}
		handler := func(ctx context.Context, req any) (any, error) {
			return fn(ctx, &cs.respShared, req.(*hyperpb.Message))
		}
		respAny, err := interceptor(&cs.ctx, cs.req, info, handler)
		if err != nil {
			return nil, err
		}
		if hm, ok := respAny.(*hyperpb.Message); ok {
			cs.resp = hm
			handedOff = true
			return cs, nil
		}
		if hw, ok := respAny.(hyperpb.Wrapper); ok {
			cs.resp = hw.HyperMessage()
			handedOff = true
			return cs, nil
		}
		// Interceptor substituted a standard proto.Message; defer releases cs.
		return respAny, nil
	}
}

// RegisterService registers a set of hyperpb-rw unary methods on a standard
// google.golang.org/grpc server under serviceName (e.g. "enterprise.v1.GatewayService").
//
// The grpc.Server must be constructed with grpc.ForceServerCodecV2(hypergrpc.NewCodec()).
func RegisterService(s grpc.ServiceRegistrar, serviceName string, methods ...Method) {
	owner := newServiceOwner()
	descs := make([]grpc.MethodDesc, len(methods))
	for i, m := range methods {
		fullMethod := "/" + serviceName + "/" + m.Name
		descs[i] = grpc.MethodDesc{
			MethodName: m.Name,
			Handler:    owner.makeMethodHandler(fullMethod, m.ReqType, m.Handler),
		}
	}
	sd := &grpc.ServiceDesc{
		ServiceName: serviceName,
		HandlerType: (*any)(nil),
		Methods:     descs,
		Metadata:    serviceName,
	}
	s.RegisterService(sd, owner)
}

// TypedMethodSpec matches the HyperMethodSpec emitted by protoc-gen-go-hyperpb
// (grpc=true) so RegisterPooledTypedService can run any standard generated
// hyperpb Server implementation with pooled arenas and zero-copy frame pinning.
type TypedMethodSpec struct {
	Name    string
	ReqType *hyperpb.MessageType
	Invoke  func(srv any, ctx context.Context, req *hyperpb.Message) (*hyperpb.Message, error)
}

// RegisterPooledTypedService registers a protoc-gen-go-hyperpb Server
// implementation on s in opt-in pooled-arena mode (0-alloc server hot path,
// exposing the response arena via RespArena(ctx)).
//
// For 100% GC-safe mode (zero lifetime constraints), call the generated
// Register<Service>Server(s, impl) directly instead.
func RegisterPooledTypedService(s grpc.ServiceRegistrar, serviceName string, impl any, specs []TypedMethodSpec) {
	methods := make([]Method, len(specs))
	for i, sp := range specs {
		invoke := sp.Invoke
		methods[i] = Method{
			Name:    sp.Name,
			ReqType: sp.ReqType,
			Handler: func(ctx context.Context, _ *hyperpb.Shared, req *hyperpb.Message) (*hyperpb.Message, error) {
				return invoke(impl, ctx, req)
			},
		}
	}
	RegisterService(s, serviceName, methods...)
}

type clientState struct {
	reqShared  hyperpb.Shared
	respShared hyperpb.Shared
	resp       clientRespTarget
}

// Client is an optional client-side helper for invoking unary gRPC RPCs with
// pooled hyperpb-rw arenas on the caller side as well.
//
// Note: Using Client is completely optional. Standard generated gRPC clients
// talk to a hypergrpc server out of the box with zero client changes.
type Client struct {
	cc        grpc.ClientConnInterface
	codecOpt  grpc.CallOption
	statePool sync.Pool
}

// NewClient wraps a standard *grpc.ClientConn (or any ClientConnInterface) for
// zero-copy pooled hyperpb-rw client RPCs.
func NewClient(cc grpc.ClientConnInterface, codec *Codec) *Client {
	if codec == nil {
		codec = NewCodec()
	}
	c := &Client{
		cc:       cc,
		codecOpt: grpc.ForceCodecV2(codec),
	}
	c.statePool.New = func() any {
		return &clientState{}
	}
	return c
}

// Invoke runs a unary RPC using pooled *hyperpb.Shared arenas for both
// request construction and zero-copy response decoding.
func (c *Client) Invoke(
	ctx context.Context,
	fullMethod string,
	reqTy, respTy *hyperpb.MessageType,
	build func(shared *hyperpb.Shared, req *hyperpb.Message) error,
	handle func(resp *hyperpb.Message) error,
	opts ...grpc.CallOption,
) error {
	cs := c.statePool.Get().(*clientState)
	defer func() {
		if cs.resp.buf != nil {
			cs.resp.buf.Free()
			cs.resp.buf = nil
		}
		cs.resp.msg = nil
		cs.reqShared.Free()
		cs.respShared.Free()
		c.statePool.Put(cs)
	}()

	req := cs.reqShared.NewMessage(reqTy)
	if build != nil {
		if err := build(&cs.reqShared, req); err != nil {
			return err
		}
	}
	cs.resp.msg = cs.respShared.NewMessage(respTy)

	if len(opts) == 0 {
		if err := c.cc.Invoke(ctx, fullMethod, req, &cs.resp, c.codecOpt); err != nil {
			return err
		}
	} else {
		callOpts := make([]grpc.CallOption, 0, len(opts)+1)
		callOpts = append(callOpts, c.codecOpt)
		callOpts = append(callOpts, opts...)
		if err := c.cc.Invoke(ctx, fullMethod, req, &cs.resp, callOpts...); err != nil {
			return err
		}
	}
	if handle != nil {
		return handle(cs.resp.msg)
	}
	return nil
}

// InvokePrebuilt sends a pre-built request message (e.g. reused across
// benchmark iterations) and decodes the response into a pooled arena passed to
// handle.
func (c *Client) InvokePrebuilt(
	ctx context.Context,
	fullMethod string,
	req *hyperpb.Message,
	respTy *hyperpb.MessageType,
	handle func(resp *hyperpb.Message) error,
	opts ...grpc.CallOption,
) error {
	cs := c.statePool.Get().(*clientState)
	defer func() {
		if cs.resp.buf != nil {
			cs.resp.buf.Free()
			cs.resp.buf = nil
		}
		cs.resp.msg = nil
		cs.respShared.Free()
		c.statePool.Put(cs)
	}()
	cs.resp.msg = cs.respShared.NewMessage(respTy)

	if len(opts) == 0 {
		if err := c.cc.Invoke(ctx, fullMethod, req, &cs.resp, c.codecOpt); err != nil {
			return err
		}
	} else {
		callOpts := make([]grpc.CallOption, 0, len(opts)+1)
		callOpts = append(callOpts, c.codecOpt)
		callOpts = append(callOpts, opts...)
		if err := c.cc.Invoke(ctx, fullMethod, req, &cs.resp, callOpts...); err != nil {
			return err
		}
	}
	if handle != nil {
		return handle(cs.resp.msg)
	}
	return nil
}
