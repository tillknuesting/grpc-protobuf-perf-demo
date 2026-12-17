// Package vtcodec provides a google.golang.org/grpc encoding.CodecV2 backed by
// vtprotobuf-generated MarshalToSizedBufferVT / UnmarshalVT methods, falling
// back to google.golang.org/protobuf for messages without vtprotobuf codegen.
package vtcodec

import (
	"fmt"

	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/mem"
	"google.golang.org/protobuf/proto"
)

// Name matches the default gRPC protobuf content-subtype ("proto") so clients
// and servers remain 100% wire-compatible with stock google.golang.org/grpc.
const Name = "proto"

type vtMessage interface {
	MarshalToSizedBufferVT([]byte) (int, error)
	UnmarshalVT([]byte) error
	SizeVT() int
}

// Codec implements google.golang.org/grpc/encoding.CodecV2 using vtprotobuf.
type Codec struct {
	pool mem.BufferPool
}

// New returns a vtprotobuf CodecV2 backed by gRPC's default buffer pool.
func New() *Codec {
	return &Codec{pool: mem.DefaultBufferPool()}
}

func (c *Codec) Name() string { return Name }

func (c *Codec) Marshal(v any) (mem.BufferSlice, error) {
	if vt, ok := v.(vtMessage); ok {
		size := vt.SizeVT()
		if size == 0 {
			return mem.BufferSlice{mem.SliceBuffer(nil)}, nil
		}
		if mem.IsBelowBufferPoolingThreshold(size) {
			buf := make([]byte, size)
			n, err := vt.MarshalToSizedBufferVT(buf)
			if err != nil {
				return nil, err
			}
			return mem.BufferSlice{mem.SliceBuffer(buf[:n])}, nil
		}
		bp := c.pool.Get(size)
		n, err := vt.MarshalToSizedBufferVT((*bp)[:size])
		if err != nil {
			c.pool.Put(bp)
			return nil, err
		}
		*bp = (*bp)[:n]
		return mem.BufferSlice{mem.NewBuffer(bp, c.pool)}, nil
	}

	pm, ok := v.(proto.Message)
	if !ok {
		return nil, fmt.Errorf("vtcodec: failed to marshal %T (want vtMessage or proto.Message)", v)
	}
	size := proto.Size(pm)
	opts := proto.MarshalOptions{UseCachedSize: true}
	if mem.IsBelowBufferPoolingThreshold(size) {
		b, err := opts.Marshal(pm)
		if err != nil {
			return nil, err
		}
		return mem.BufferSlice{mem.SliceBuffer(b)}, nil
	}
	bp := c.pool.Get(size)
	out, err := opts.MarshalAppend((*bp)[:0], pm)
	if err != nil {
		c.pool.Put(bp)
		return nil, err
	}
	*bp = out
	return mem.BufferSlice{mem.NewBuffer(bp, c.pool)}, nil
}

func (c *Codec) Unmarshal(data mem.BufferSlice, v any) error {
	buf := data.MaterializeToBuffer(c.pool)
	defer buf.Free()

	if vt, ok := v.(vtMessage); ok {
		return vt.UnmarshalVT(buf.ReadOnlyData())
	}
	pm, ok := v.(proto.Message)
	if !ok {
		return fmt.Errorf("vtcodec: failed to unmarshal into %T (want vtMessage or proto.Message)", v)
	}
	return proto.Unmarshal(buf.ReadOnlyData(), pm)
}

var _ encoding.CodecV2 = (*Codec)(nil)
