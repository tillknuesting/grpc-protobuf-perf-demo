# grpc-protobuf-perf-demo

A runnable **203-RPC enterprise Go gRPC microservice** (`proto/enterprise.proto`, 3,292 lines) comparing five Protobuf serialization modes over real `google.golang.org/grpc` (HTTP/2 over TCP and `bufconn`):

1. **Stock `google.golang.org/protobuf` v1.36.12** — standard gRPC baseline
2. **`vtprotobuf` codegen** — via [`pkg/vtcodec`](pkg/vtcodec/vtcodec.go) (`2.9 MiB` / `128,741` lines of generated wire parsers/encoders)
3. **[`tillknuesting/protobuf-go`](https://github.com/tillknuesting/protobuf-go) (`protobuf-fast`)** — **1-line `go.mod` `replace`**, 100% Open-API drop-in, zero code changes, bounded GC-safe decode slabs + LE packed copy + SWAR varints + single-pass backward marshal
4. **[`tillknuesting/hyperpb-go`](https://github.com/tillknuesting/hyperpb-go) + `protoc-gen-go-hyperpb` (100% GC-safe mode)** — thin Opaque-style generated typed wrappers (`*hpb.LogRecord`, `*hpb.OrderBatch`) + standard generated `hpb.GatewayServiceServer` handlers; **1 arena per RPC, safe to retain `req`/`resp` forever, zero manual `Free()`**
5. **[`tillknuesting/hyperpb-go`](https://github.com/tillknuesting/hyperpb-go) + `protoc-gen-go-hyperpb` (opt-in pooled mode)** — the **exact same generated typed handler code** registered via [`pkg/hypergrpc`](pkg/hypergrpc/hypergrpc.go) with pooled `hyperpb.Shared` arenas + zero-copy `mem.Buffer` pinning (matches hand-bound `MustBind[S]` `hyperpb-rw` with zero wrapper overhead!)

All server engines are **100% wire-compatible with standard gRPC clients** (`CodecV2.Name() == "proto"`), verified across all 32 client/server pairs over `bufconn` and real TCP with `go test -race`.

![gRPC Microservice Protobuf Benchmark](charts/grpc-comparison.svg)

---

## Three Ways to Adopt Faster Protobuf in Go gRPC

### Option 1 — 1-line 100% Open-API drop-in (`tillknuesting/protobuf-go`)

Zero code changes; keeps standard generated `*pb.X` structs (`req.Fields["k"] = "v"`, `req.Orders[0].Customer.Name`) and beats `vtprotobuf` on all 4 server workloads:

```go
// go.mod
replace google.golang.org/protobuf => github.com/tillknuesting/protobuf-go v0.0.0-20261217141144-1eee9b791df6
```

### Option 2 — Drop-in typed gRPC handlers with `protoc-gen-go-hyperpb` (GC-safe OR Pooled)

Install the thin wrapper generator from `tillknuesting/hyperpb-go` (emits zero-overhead `type Foo hyperpb.Message` definitions + inline getters/setters + standard gRPC interfaces, while all parsing/marshaling stays on `hyperpb`'s single O(1) bytecode VM):

```bash
go install github.com/tillknuesting/hyperpb-go/cmd/protoc-gen-go-hyperpb@latest
protoc --go-hyperpb_out=. --go-hyperpb_opt=paths=source_relative,grpc=true enterprise.proto
```

Write completely ordinary typed Go gRPC handlers — **zero `MustBind[S]` boilerplate and zero `CompileMessageDescriptor` calls**:

```go
type HyperGenServer struct{}

func (s *HyperGenServer) EnrichLog(_ context.Context, req *hpb.LogRecord) (*hpb.LogRecord, error) {
    req.SetService("checkout-api-v2")
    req.SetFields("enriched_by", "edge-gateway-eu1")
    req.SetFields("edge_pop", "fra-01")
    return req, nil
}

func (s *HyperGenServer) IngestOrderBatch(ctx context.Context, req *hpb.OrderBatch) (*hpb.OrderBatchSummary, error) {
    // RespArena(ctx) is nil in GC-safe mode (allocates a normal GC-managed arena)
    // and returns the pooled response arena in opt-in pooled mode!
    resp := hpb.NewOrderBatchSummaryIn(hypergrpc.RespArena(ctx))
    resp.SetBatchId(req.GetBatchId())
    for i := 0; i < req.OrdersLen(); i++ {
        ord := req.OrdersAt(i)
        // ...
    }
    return resp, nil
}
```

Then choose your safety vs latency mode in **one line** at server startup:

```go
srv := grpc.NewServer(grpc.ForceServerCodecV2(hypergrpc.NewCodec()))

// Mode A: 100% GC-safe default (retain req/resp anywhere; 2.06x TCP speedup on OrderBatch)
hpb.RegisterGatewayServiceServer(srv, service.NewHyperGenServer())

// Mode B: Opt-in pooled arenas (0-alloc server hot path; 2.30x TCP speedup, 74x fewer allocs)
service.NewHyperGenServer().RegisterPooled(srv)
```

> Standard generated `pb.NewGatewayServiceClient(conn)` clients (as well as Python/Java/Rust/`grpcurl`) talk to both modes unchanged. Non-`hyperpb` services (health checks, reflection) coexist on the same `*grpc.Server` via automatic `google.golang.org/protobuf` fallback in [`pkg/hypergrpc`](pkg/hypergrpc/hypergrpc.go).

---

## Enterprise Schema (`proto/enterprise.proto`)

[`cmd/genproto`](cmd/genproto/main.go) generates a **3,292-line `.proto` with 203 unary RPCs**:

| Workload | Wire Size | Shape & Handler Logic |
|---|---:|---|
| `EnrichLog` | 1.63 KiB | Log record + 20-entry `map<string,string>` + stack trace; mutates `service` and upserts 2 map keys |
| `IngestOrderBatch` | 42.7 KiB | 150 nested `OrderRecord`s (`Customer → Address`, `LineItem`s, `attrs` map); aggregates revenue & counts by region |
| `IngestTelemetry` | 35.2 KiB | 2,000 packed `double` readings + 2,000 `int64` timestamps + 2,000 `float` temps; computes min/max/avg |
| `Dispatch200RPCs` | 168 B × 200 | Random calls across 200 distinct typed RPCs (`HandleEntity000..199`) to stress L1i/L2 caches & codegen size |

---

## Benchmark Results

Measured on **Raspberry Pi 4 (ARM64 Cortex-A72, 48 KiB L1i)**, Go `1.27.4`, `google.golang.org/grpc v1.86.0`, **5-sample medians** (`results/grpc-stock.txt`, `results/grpc-pbfast.txt`, `results/binary-size.txt`).

### 1. Server-Side Pipeline (`CodecV2.Unmarshal → Handler → CodecV2.Marshal`, `-cpu=1`)

| RPC Workload | Stock `protobuf` | `vtprotobuf` (2.1 MiB codegen) | `protobuf-fast` (1-line drop-in) | `hyperpb-gen` (100% GC-safe) | `hyperpb-gen` (opt-in pooled) | Hand-bound `hyperpb-rw` |
|---|---:|---:|---:|---:|---:|---:|
| **`EnrichLog`** (1.6 KiB) | 81.55 µs · 229 allocs | 28.17 µs (2.89×) · 61 allocs | **20.53 µs (3.97×)** · 8 allocs | 25.01 µs (3.26×) · 8 allocs | **10.88 µs (7.50×)** · **1 alloc** (16 B) | 10.93 µs (7.46×) · 1 alloc |
| **`IngestOrderBatch`** (42.7 KiB) | 2.38 ms · 7,833 allocs | 1.25 ms (1.90×) · 5,417 allocs | **880 µs (2.70×)** · **360 allocs** | **817 µs (2.91×)** · **20 allocs** | **348 µs (6.83×)** · **1 alloc** (16 B) | 346 µs (6.87×) · 1 alloc |
| **`IngestTelemetry`** (35.2 KiB) | 161.6 µs · 9 allocs | 165.5 µs (0.98×) · 9 allocs | **105.7 µs (1.53×)** · 9 allocs | 163.3 µs (0.99×) · 10 allocs | **45.2 µs (3.57×)** · **1 alloc** (16 B) | 44.6 µs (3.62×) · 1 alloc |
| **`Dispatch200RPCs`** (200 types) | 24.40 µs · 52 allocs | 17.55 µs (1.39×) · 24 allocs | **10.31 µs (2.37×)** · 10 allocs | 14.35 µs (1.70×) · 8 allocs | **5.93 µs (4.12×)** · **2 allocs** | 5.32 µs (4.58×) · 2 allocs |

### 2. Real End-to-End gRPC over HTTP/2 TCP Loopback (`127.0.0.1`, 4 cores)

| RPC Workload | Stock `protobuf` | `StdCli → HyperSrv` (zero client changes) | `vtprotobuf` | `protobuf-fast` (1-line drop-in) | `hyperpb-gen` (100% GC-safe) | `hyperpb-gen` (opt-in pooled) |
|---|---:|---:|---:|---:|---:|---:|
| **`IngestOrderBatch`** (42.7 KiB) | 4.65 ms · 288 KiB · 10,394 allocs | 3.20 ms (1.46×) · 64.5 KiB · 2,562 allocs | 2.91 ms (1.60×) · 229 KiB · 5,565 allocs | **2.77 ms (1.68×)** · 215 KiB · **501 allocs** | **2.26 ms (2.06×)** · 227 KiB · **164 allocs** | **2.02 ms (2.30×)** · **12.4 KiB** · **141 allocs** |
| **`IngestTelemetry`** (35.2 KiB) | 1.64 ms · 52.1 KiB · 150 allocs | 1.50 ms (1.10×) · 14.6 KiB · 142 allocs | 1.61 ms (1.02×) · 52.2 KiB · 153 allocs | 1.66 ms (0.99×) · 49.2 KiB · 150 allocs | **1.34 ms (1.23×)** · 69.4 KiB · 156 allocs | **1.22 ms (1.35×)** · **9.3 KiB** · **144 allocs** |
| **`EnrichLog`** (1.6 KiB) | 688 µs · 21.5 KiB · 587 allocs | 634 µs (1.08×) · 14.9 KiB · 359 allocs | 512 µs (1.34×) · 16.3 KiB · 254 allocs | **498 µs (1.38×)** · 14.5 KiB · 141 allocs | 547 µs (1.26×) · 17.2 KiB · 144 allocs | **504 µs (1.37×)** · **8.2 KiB** · **131 allocs** |
| **`Dispatch200RPCs`** (168 B) | 540 µs · 11.5 KiB · 234 allocs | 558 µs (0.97×) · 10.1 KiB · 184 allocs | 484 µs (1.12×) · 10.7 KiB · 181 allocs | 525 µs (1.03×) · 10.6 KiB · 148 allocs | 512 µs (1.05×) · 11.8 KiB · 147 allocs | **499 µs (1.08×)** · **8.7 KiB** · **137 allocs** |

*(Over in-memory `bufconn`, `IngestOrderBatch` reaches **2.63×** on `hyperpb-gen` pooled, **2.30×** on `hyperpb-gen` GC-safe, and **1.90×** on `protobuf-fast`.)*

### 3. Compiled `.text` Footprint & Hot-Path L1i Working Set (`go tool nm -size`)

| Component | Compiled `.text` | Scaling & Hot-Path Behavior |
|---|---:|---|
| **`vtprotobuf` generated methods** (1,045 funcs) | **2,126.9 KiB** | **O(N) — ALL 2,127 KiB touched on the 200-RPC hot path** (`UnmarshalVT`/`MarshalVT`/`SizeVT`) |
| `hyperpb-rw` bytecode VM | 1,414.2 KiB | **O(1)** — shared VM across all 203 (or 2,000) RPCs |
| `protobuf-fast` runtime | 787.3 KiB | **O(1)** — shared FastVM table engine |
| `google.golang.org/grpc` core | 481.7 KiB | **O(1)** |
| `gen/pb` standard descriptors/structs | 269.4 KiB | Small getters + descriptor metadata |
| **`gen/hpb` 200-RPC hot methods** (`GetEndpoint`/`SetEndpoint`/`SetHeaders`) | **96.9 KiB** | **22× smaller hot-path L1i working set than `vtprotobuf`** *(total `gen/hpb` binary `.text` is 1,713 KiB only because Go's linker retains uncalled exported methods on `proto.Message` types; uncalled methods never enter L1i!)* |

---

## Which Engine Should You Pick?

- **Want zero code changes and Open-API Go structs?** Use **`tillknuesting/protobuf-go` (`protobuf-fast`)** — 1 line in `go.mod`, beats `vtprotobuf` on all 4 server workloads (`2.37×–3.97×` vs stock, up to `21.8×` fewer allocs) with O(1) runtime size.
- **Want typed generated gRPC handlers with zero lifetime footguns and even faster large-payload throughput?** Use **`protoc-gen-go-hyperpb` in GC-safe mode** — `2.06×` faster over real TCP on `OrderBatch` (`63×` fewer allocs), 100% safe to retain `req`/`resp` anywhere.
- **Building a hot, CPU/GC-saturated gateway where handlers don't retain `req`?** Flip **one registration line** to **`protoc-gen-go-hyperpb` pooled mode** — `3.57×–7.50×` server pipeline (`1 alloc / 16 B`), `2.30×` real TCP (`23×` less heap, `74×` fewer allocs), zero overhead vs hand-bound `MustBind[S]`.

---

## Quick Start

```bash
# Run all 32 cross-engine wire-interop tests (bufconn + TCP + GC retention + interceptors) with -race
make test-race

# Start the 203-RPC microservice with any engine:
#   std | vt | hyperpb | hypergen-gc | hypergen-pooled
go run ./cmd/server -engine=hypergen-gc -addr=127.0.0.1:50051

# Send real HTTP/2 TCP traffic from a 100% standard generated gRPC client
go run ./cmd/loadgen -addr=127.0.0.1:50051 -rpc=all -n=500 -c=4

# Reproduce benchmarks & regenerate charts/grpc-comparison.svg
make bench
make bench-pbfast PROTOBUF_FAST_DIR=/path/to/protobuf-go
make chart
```

---

## Related Repositories & Upstream Fixes

- [`tillknuesting/hyperpb-go`](https://github.com/tillknuesting/hyperpb-go) — Read-write fork of `bufbuild/hyperpb-go` (Tier 1/2/3, shared `CompileFileDescriptor` Library, `cmd/protoc-gen-go-hyperpb`)
- [`tillknuesting/protobuf-go`](https://github.com/tillknuesting/protobuf-go) — 100% drop-in optimized fork of `google.golang.org/protobuf` (`protobuf-fast`)
- [`tillknuesting/golang-protobuf-json`](https://github.com/tillknuesting/golang-protobuf-json) — 11-library serialization + 512-type L1i cache-thrashing benchmark suite
- Upstream `bufbuild/hyperpb-go` bugs discovered while building this demo:
  1. `Shared.Free()` panic on unused zero-value arena: [`bufbuild/hyperpb-go#52`](https://github.com/bufbuild/hyperpb-go/issues/52) & PR [`#53`](https://github.com/bufbuild/hyperpb-go/pull/53)
  2. `RelocatePageBoundary` `cap(data)` memory amplification on subslices of pooled gRPC buffers: [`bufbuild/hyperpb-go#54`](https://github.com/bufbuild/hyperpb-go/issues/54) & PR [`#55`](https://github.com/bufbuild/hyperpb-go/pull/55) (also fixed in `tillknuesting/hyperpb-go` @ `781109b`)
