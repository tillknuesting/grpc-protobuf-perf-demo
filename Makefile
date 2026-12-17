.PHONY: generate test test-race bench bench-pbfast chart build clean

PROTOBUF_FAST_DIR ?= ../protobuf-go

generate:
	go run ./cmd/genproto

test:
	go test -v ./...

test-race:
	go test -v -race ./...

build:
	go build ./cmd/server ./cmd/loadgen

bench:
	mkdir -p results
	{ \
		echo "# ServerPipeline (-cpu=1)"; \
		go test -run=^$$ -bench='^BenchmarkServerPipeline$$' -cpu=1 -benchtime=500ms -count=5 -benchmem .; \
		echo "# GRPCBufconn"; \
		go test -run=^$$ -bench='^BenchmarkGRPCBufconn$$' -benchtime=500ms -count=5 -benchmem .; \
		echo "# GRPCTCP"; \
		go test -run=^$$ -bench='^BenchmarkGRPCTCP$$' -benchtime=500ms -count=5 -benchmem .; \
	} | tee results/grpc-stock.txt

# Benchmarks tillknuesting/protobuf-go ("protobuf-fast") with zero code changes
# by temporarily overlaying google.golang.org/protobuf via a scratch go.work.
bench-pbfast:
	@if [ ! -d "$(PROTOBUF_FAST_DIR)" ]; then \
		echo "Set PROTOBUF_FAST_DIR=/path/to/protobuf-go (clone https://github.com/tillknuesting/protobuf-go)"; \
		exit 1; \
	fi
	mkdir -p results
	WORK=$$(mktemp /tmp/pbfast.XXXXXX.work); \
	printf 'go 1.27.4\n\nuse (\n\t%s\n\t%s\n)\n' "$$(pwd)" "$$(cd $(PROTOBUF_FAST_DIR) && pwd)" > "$$WORK"; \
	{ \
		echo "# ServerPipeline protobuf-fast (-cpu=1)"; \
		GOWORK="$$WORK" go test -run=^$$ -bench='^BenchmarkServerPipeline/.*/Std$$' -cpu=1 -benchtime=500ms -count=5 -benchmem .; \
		echo "# GRPCBufconn protobuf-fast"; \
		GOWORK="$$WORK" go test -run=^$$ -bench='^BenchmarkGRPCBufconn/.*/Std$$' -benchtime=500ms -count=5 -benchmem .; \
		echo "# GRPCTCP protobuf-fast"; \
		GOWORK="$$WORK" go test -run=^$$ -bench='^BenchmarkGRPCTCP/.*/Std$$' -benchtime=500ms -count=5 -benchmem .; \
	} | tee results/grpc-pbfast.txt; \
	rm -f "$$WORK"

chart:
	go run ./cmd/charts
