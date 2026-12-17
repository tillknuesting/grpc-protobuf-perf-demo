# grpc-protobuf-perf-demo

A runnable **203-RPC enterprise Go gRPC microservice** (`proto/enterprise.proto`, 3,292 lines) comparing four Protobuf serialization engines over real `google.golang.org/grpc` (HTTP/2 over TCP and `bufconn`):

1. **Stock `google.golang.org/protobuf` v1.36.12** — standard gRPC baseline
2. **`vtprotobuf` codegen** — via [`pkg/vtcodec`](pkg/vtcodec/vtcodec.go) (`2.9 MiB` / `128,741` lines of generated Go code)
3. **[`tillknuesting/protobuf-go`](https://github.com/tillknuesting/protobuf-go) (`protobuf-fast`)** — **1-line `go.mod` `replace`**, zero code changes, standard Go structs
4. **[`tillknuesting/hyperpb-go`](https://github.com/tillknuesting/hyperpb-go) (`hyperpb-rw` Tier 1+2+3)** — zero-codegen bytecode VM + arena-backed read/write + `hyperpb.MustBind[S]` handles via [`pkg/hypergrpc`](pkg/hypergrpc/hypergrpc.go), **100% wire-compatible with standard gRPC clients**

![gRPC Microservice Protobuf Benchmark](charts/grpc-comparison.svg)

---

## Can you use `hyperpb-rw` normally with `google.golang.org/grpc`?

**Yes — with one important architectural distinction:**

- **On the wire:** `pkg/hypergrpc` registers an `encoding.CodecV2` whose `Name()` is `"proto"`, so **any standard gRPC client** (Go, Java, Python, Rust, `grpcurl`) can call a `hyperpb-rw` gRPC server with **zero client changes** (`TestCrossEngineGRPCInterop` verifies all client/server pairs produce `proto.Equal` results over TCP and `bufconn`). Non-`hyperpb` messages automatically fall back to `google.golang.org/protobuf`, so standard gRPC health/reflection services coexist on the same `*grpc.Server`.
- **In Go handler code:** Unlike `protobuf-fast` (which is a drop-in replacement behind standard generated `*pb.X` structs), `hyperpb-rw` operates on arena-allocated `*hyperpb.Message` values accessed via zero-reflection `hyperpb.MustBind[S]` handles rather than generated Go structs. `pkg/hypergrpc` hides all arena pooling and zero-copy `mem.Buffer` ref-counting behind a clean `RegisterService` helper and stays compatible with standard `grpc.UnaryServerInterceptor`s.

### Option A — 1-line drop-in (`tillknuesting/protobuf-go` / `protobuf-fast`)

Keep 100% standard `google.golang.org/grpc` and generated `*pb.X` structs:

```go
// go.mod
replace google.golang.org/protobuf => github.com/tillknuesting/protobuf-go v0.0.0-20261216104652-62afd740ef28
```

### Option B — Maximum speed & ~0 server GC (`tillknuesting/hyperpb-go` + `pkg/hypergrpc`)

Bind field handles once at startup and mount the `CodecV2` on your standard `*grpc.Server`:

```go
type logAccess struct {
    Service hyperpb.StringField          `hyperpb:"service"`
    Fields  hyperpb.StringStringMapField `hyperpb:"fields"`
}

logTy := hyperpb.CompileMessageDescriptor((&pb.LogRecord{}).ProtoReflect().Descriptor())
logH  := hyperpb.MustBind[logAccess](logTy)

srv := grpc.NewServer(grpc.ForceServerCodecV2(hypergrpc.NewCodec()))
hypergrpc.RegisterService(srv, pb.GatewayServiceName, hypergrpc.Method{
    Name:    "EnrichLog",
    ReqType: logTy,
    Handler: func(ctx context.Context, _ *hyperpb.Shared, req *hyperpb.Message) (*hyperpb.Message, error) {
        logH.Service.Set(req, "checkout-api-v2")
        logH.Fields.Set(req, "enriched_by", "edge-gateway-eu1")
        logH.Fields.Set(req, "edge_pop", "fra-01")
        return req, nil
    },
})
```

> **Lifecycle rule:** Do not retain references to `req`, `resp`, or strings sliced from `req` after returning from the handler. `pkg/hypergrpc` pins gRPC's incoming `mem.Buffer` (`WithAllowAlias(true)`) during handler execution, marshals the response into a pooled `mem.Buffer` via single-pass `MarshalAppend`, and immediately releases the frame buffer and resets the pooled `hyperpb.Shared` arena back to `sync.Pool`.

---

## Enterprise Schema (`proto/enterprise.proto`)

To model a realistic large microservice rather than a toy single-message benchmark, [`cmd/genproto`](cmd/genproto/main.go) generates a **3,292-line `.proto` with 203 unary RPCs**:

| Workload | Wire Size | Shape & Handler Logic |
|---|---:|---|
| `EnrichLog` | 1.63 KiB | Log record + 20-entry `map<string,string>` + stack trace; mutates `service` and upserts 2 map keys |
| `IngestOrderBatch` | 42.7 KiB | 150 nested `OrderRecord`s (`Customer → Address`, `LineItem`s, `attrs` map); aggregates revenue & counts by region |
| `IngestTelemetry` | 35.2 KiB | 2,000 packed `double` readings + 2,000 `int64` timestamps + 2,000 `float` temps; computes min/max/avg |
| `Dispatch200RPCs` | 168 B × 200 | Random calls across 200 distinct typed RPCs (`HandleEntity000..199`) to stress L1i/L2 caches & binary size |

---

## Benchmark Results

Measured on **Raspberry Pi 4 (ARM64 Cortex-A72, 48 KiB L1i)**, Go `1.27.4`, `google.golang.org/grpc v1.86.0`, **5-sample medians** (`results/grpc-stock.txt`, `results/grpc-pbfast.txt`, `results/binary-size.txt`).

### 1. Server-Side Pipeline (`CodecV2.Unmarshal → Handler → CodecV2.Marshal`, `-cpu=1`)

Isolates the server CPU and GC cost directly controlled by your Protobuf engine:

| RPC Workload | Stock `protobuf` | `protobuf-fast` (1-line replace) | `vtprotobuf` (2.1 MiB codegen) | `hyperpb-rw` (`pkg/hypergrpc`) |
|---|---:|---:|---:|---:|
| **`EnrichLog`** (1.6 KiB) | 79.45 µs · 229 allocs | **21.23 µs (3.74×)** · 8 allocs | 28.39 µs (2.80×) · 61 allocs | **10.68 µs (7.44×)** · **1 alloc** (16 B) |
| **`IngestOrderBatch`** (42.7 KiB) | 2.34 ms · 7,833 allocs | **1.14 ms (2.04×)** · 1,248 allocs | 1.27 ms (1.84×) · 5,417 allocs | **344 µs (6.80×)** · **1 alloc** (16 B) |
| **`IngestTelemetry`** (35.2 KiB) | 163.5 µs · 9 allocs | 152.2 µs (1.07×) · 12 allocs | 171.1 µs (0.96×) · 9 allocs | **44.6 µs (3.67×)** · **1 alloc** (16 B) |
| **`Dispatch200RPCs`** (200 types) | 24.10 µs · 52 allocs | **13.79 µs (1.75×)** · 15 allocs | 17.80 µs (1.35×) · 24 allocs | **5.23 µs (4.61×)** · **2 allocs** (112 B) |

> Notice that **`tillknuesting/protobuf-go` beats `vtprotobuf` on all 4 server workloads** with zero generated code, while **`hyperpb-rw` is 3.67×–7.44× faster than stock** with virtually zero server heap allocations (the single `16 B` allocation is the 1-element `mem.BufferSlice` returned to gRPC).

### 2. Real End-to-End gRPC over HTTP/2 TCP Loopback (`127.0.0.1`, 4 cores)

Includes full HTTP/2 framing, flow control, and kernel TCP loopback:

| RPC Workload | Stock `protobuf` | `StdCli → HyperSrv` (zero client changes) | `protobuf-fast` | `vtprotobuf` | `hyperpb-rw` (both sides) |
|---|---:|---:|---:|---:|---:|
| **`IngestOrderBatch`** (42.7 KiB) | 4.70 ms · 306 KiB · 10,395 allocs | **3.25 ms (1.45×)** · 69.5 KiB · 2,562 allocs | **2.87 ms (1.64×)** · 200 KiB · 1,393 allocs | 2.85 ms (1.65×) · 225 KiB · 5,565 allocs | **1.99 ms (2.36×)** · **12.3 KiB** · **141 allocs** |
| **`IngestTelemetry`** (35.2 KiB) | 1.61 ms · 52.3 KiB · 150 allocs | 1.48 ms (1.08×) · 12.0 KiB · 142 allocs | 1.58 ms (1.01×) · 57.9 KiB · 153 allocs | 1.59 ms (1.01×) · 52.1 KiB · 153 allocs | **1.18 ms (1.36×)** · **9.2 KiB** · 144 allocs |
| **`EnrichLog`** (1.6 KiB) | 651 µs · 21.6 KiB · 587 allocs | 612 µs (1.06×) · 14.9 KiB · 359 allocs | **521 µs (1.25×)** · 14.5 KiB · 141 allocs | 489 µs (1.33×) · 16.3 KiB · 254 allocs | **483 µs (1.35×)** · **8.3 KiB** · **131 allocs** |
| **`Dispatch200RPCs`** (168 B) | 533 µs · 11.5 KiB · 234 allocs | 534 µs (1.00×) · 10.1 KiB · 184 allocs | 486 µs (1.10×) · 11.2 KiB · 158 allocs | 462 µs (1.15×) · 10.7 KiB · 181 allocs | **483 µs (1.10×)** · **8.8 KiB** · **137 allocs** |

*(In-memory `bufconn` results in `results/grpc-stock.txt` & `results/grpc-pbfast.txt` follow the same trend with higher speedups: `IngestOrderBatch` reaches **2.59×** on `hyperpb-rw` and **1.75×** on `protobuf-fast`, `EnrichLog` **1.64×** / **1.57×**, `Dispatch200RPCs` **1.25×**.)*

### 3. Binary `.text` Footprint (`go tool nm -size` on `cmd/server`)

| Component | Compiled `.text` Size | Scaling with Schema Size |
|---|---:|---|
| **`vtprotobuf` generated methods** (`1,045` funcs) | **2,126.9 KiB** | **O(N)** — grows linearly with every new message & RPC |
| `hyperpb-rw` bytecode VM | 1,357.4 KiB | **O(1)** — shared VM across all 203 (or 2,000) RPCs |
| `google.golang.org/protobuf` runtime | 738.8 KiB | **O(1)** — shared table-driven engine |
| `google.golang.org/grpc` core | 481.3 KiB | **O(1)** |
| `gen/pb` standard descriptors/structs | 269.4 KiB | Small metadata only |

For 203 RPCs, `vtprotobuf` alone adds **more than 4× the `.text` code size of `google.golang.org/grpc` itself** (2.9 MiB of `.go` source, 128,741 lines). Compiling all 203 `hyperpb` message types + Tier 3 bindings at server startup takes **~48 ms** on a Raspberry Pi 4.

---

## Honest Trade-Offs (When to Use What)

- **Amdahl's Law matters in gRPC:** For tiny 168-byte RPCs over TCP, the ~450 µs HTTP/2 + kernel socket round-trip dominates single-request latency, though the 4.6×–7.4× lower server CPU and ~0 server GC still pay off heavily under high concurrency or CPU-saturated pods.
- **Start with `tillknuesting/protobuf-go` (`protobuf-fast`)** when you want an immediate **1.25×–1.64× end-to-end TCP speedup (2×–3.7× server codec)** and **up to 7.5× fewer allocations** via a 1-line `go.mod` change with standard generated Go structs.
- **Reach for `tillknuesting/hyperpb-go` (`hyperpb-rw` + `pkg/hypergrpc`)** on hot gateways, large nested/packed payloads (`OrderBatch`, `Telemetry`), or memory/GC-constrained services where cutting **306 KiB / 10,395 allocs → 12.3 KiB / 141 allocs** and **4.70 ms → 1.99 ms (2.36×)** over real TCP is worth writing `MustBind[S]` handlers.

---

## Quick Start

```bash
# Run cross-engine wire-interop tests (bufconn + TCP + interceptors) with -race
make test-race

# Start the 203-RPC microservice with any engine (std | vt | hyperpb)
go run ./cmd/server -engine=hyperpb -addr=127.0.0.1:50051

# In another terminal, send real traffic from a 100% standard gRPC client
go run ./cmd/loadgen -addr=127.0.0.1:50051 -rpc=all -n=500 -c=4

# Reproduce all benchmarks & regenerate charts/grpc-comparison.svg
make bench
make bench-pbfast PROTOBUF_FAST_DIR=/path/to/protobuf-go
make chart
```

---

## Related Repositories

- [`tillknuesting/hyperpb-go`](https://github.com/tillknuesting/hyperpb-go) — Read-write fork of `bufbuild/hyperpb-go` (Tier 1 single-pass Marshal, Tier 2 GC-safe mutation, Tier 3 zero-reflection `MustBind[S]`)
- [`tillknuesting/protobuf-go`](https://github.com/tillknuesting/protobuf-go) — Table-driven optimization fork of `google.golang.org/protobuf` (`protobuf-fast`)
- [`tillknuesting/golang-protobuf-json`](https://github.com/tillknuesting/golang-protobuf-json) — Full 11-library serialization + 512-type L1i cache-thrashing benchmark suite
- Upstream bug discovered while building this demo: [`bufbuild/hyperpb-go#52`](https://github.com/bufbuild/hyperpb-go/issues/52) & fix PR [`bufbuild/hyperpb-go#53`](https://github.com/bufbuild/hyperpb-go/pull/53)
