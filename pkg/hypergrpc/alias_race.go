//go:build race

package hypergrpc

// allowZeroCopyAlias is disabled under -race when a gRPC mem.Buffer has fewer
// than 9 bytes of spare capacity, avoiding Go's -d=checkptr false positive on
// hyperpb's SWAR UTF-8 overread (bufbuild/hyperpb-go#32).
const allowZeroCopyAlias = false
