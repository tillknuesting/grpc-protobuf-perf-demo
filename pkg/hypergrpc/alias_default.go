//go:build !race

package hypergrpc

// allowZeroCopyAlias enables hyperpb.WithAllowAlias(true) on gRPC mem.Buffer
// frames in normal builds. Under -race, Go enables -d=checkptr which rejects
// hyperpb's intentional <=7-byte SWAR overread past tightly-sliced buffers
// (see bufbuild/hyperpb-go#32).
const allowZeroCopyAlias = true
