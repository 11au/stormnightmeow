package grpc

import (
	"context"
	"fmt"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/encoding"
	grpcproto "google.golang.org/grpc/encoding/proto"
	"google.golang.org/grpc/mem"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/protoadapt"
)

// trackedReply carries the RPC's release bag to lifecycleProtoCodec.Marshal.
type trackedReply struct {
	msg any
	bag *rpcReleaseBag
}

func rpcLifecycleInterceptor() grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req any,
		_ *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		if bag := releaseBagFrom(ctx); bag != nil && !bag.running() {
			return nil, status.Error(codes.Canceled, "rpc canceled before start")
		}
		resp, err := handler(ctx, req)
		if err != nil || resp == nil {
			return resp, err
		}
		if bag := releaseBagFrom(ctx); bag != nil {
			return &trackedReply{msg: resp, bag: bag}, nil
		}
		return resp, nil
	}
}

// minTrackedAlloc keeps tracked response buffers above gRPC's pooling
// threshold: mem.NewBuffer returns an unpooled SliceBuffer for smaller
// capacities and would never call releaseBufferPool.Put.
const minTrackedAlloc = 512

// lifecycleProtoCodec is gRPC's proto codec, except that a *trackedReply is
// marshaled into a pooled buffer whose return to the pool releases the RPC's
// bag, so permits stay held until the response bytes are written.
//
// Constraints:
// (a) buffer capacity must exceed mem.IsBelowBufferPoolingThreshold so Put always fires;
// (b) relies on gRPC freeing buffers on write/discard/error;
// (c) assumes no response compression is registered (compression would free the
// uncompressed buffer before transport write).
type lifecycleProtoCodec struct {
	proto encoding.CodecV2
}

func newLifecycleProtoCodec() lifecycleProtoCodec {
	c := lifecycleProtoCodec{proto: encoding.GetCodecV2(grpcproto.Name)}
	if c.proto.Name() == "" {
		c.proto = encoding.GetCodecV2(grpcproto.Name)
	}
	return c
}

func (c lifecycleProtoCodec) Name() string { return grpcproto.Name }

func (c lifecycleProtoCodec) Unmarshal(data mem.BufferSlice, v any) error {
	return c.proto.Unmarshal(data, v)
}

func (c lifecycleProtoCodec) Marshal(v any) (mem.BufferSlice, error) {
	tr, ok := v.(*trackedReply)
	if !ok {
		return c.proto.Marshal(v)
	}
	msg := messageV2Of(tr.msg)
	if msg == nil {
		return nil, fmt.Errorf("proto: failed to marshal, message is %T, want proto.Message", tr.msg)
	}

	size := proto.Size(msg)
	allocSize := size
	if mem.IsBelowBufferPoolingThreshold(allocSize) {
		allocSize = minTrackedAlloc
		for mem.IsBelowBufferPoolingThreshold(allocSize) {
			allocSize *= 2
		}
	}
	pool := mem.DefaultBufferPool()
	buf := pool.Get(allocSize)
	marshaled, err := (proto.MarshalOptions{UseCachedSize: true}).MarshalAppend((*buf)[:0], msg)
	if err != nil {
		pool.Put(buf)
		return nil, err
	}
	*buf = marshaled

	if !tr.bag.markHandedOff() {
		pool.Put(buf)
		return nil, context.Canceled
	}
	return mem.BufferSlice{mem.NewBuffer(buf, releaseBufferPool{base: pool, onPut: tr.bag.release})}, nil
}

func messageV2Of(v any) proto.Message {
	switch v := v.(type) {
	case protoadapt.MessageV1:
		return protoadapt.MessageV2Of(v)
	case protoadapt.MessageV2:
		return v
	}
	return nil
}

// releaseBufferPool runs onPut after gRPC returns the response buffer.
type releaseBufferPool struct {
	base  mem.BufferPool
	onPut func()
}

func (p releaseBufferPool) Get(length int) *[]byte { return p.base.Get(length) }

func (p releaseBufferPool) Put(buf *[]byte) {
	p.base.Put(buf)
	p.onPut()
}
