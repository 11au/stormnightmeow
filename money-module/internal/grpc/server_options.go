package grpc

import (
	"log/slog"
	"time"

	"google.golang.org/grpc"
)

const (
	DefaultTransferReadMaxActive        = 8
	DefaultTransferReadMaxQueued        = 256
	DefaultSocietyReadMaxActive         = 4
	DefaultSocietyReadMaxQueued         = 64
	DefaultReadQueueWait                = 5 * time.Second
	DefaultMaxInFlight                  = 1024
	DefaultMaxConcurrentStreams  uint32 = 256
	DefaultInitialWindowSize     int32  = 64 * 1024
	DefaultInitialConnWindowSize int32  = 128 * 1024
	DefaultWriteBufferSize              = 32 * 1024
	DefaultMaxRecvMsgSize               = 64 * 1024
)

// ServerOptions returns the production gRPC server options. RecoveryInterceptor
// is outermost so a panic in any handler (or in the logging/metadata
// interceptor) becomes an INTERNAL error for that one request instead of
// crashing the whole process.
func ServerOptions(logger *slog.Logger, maxInFlight int) []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.InTapHandle(inTapHandle(maxInFlight)),
		grpc.StatsHandler(rpcLifecycleStatsHandler{}),
		grpc.ForceServerCodecV2(newLifecycleProtoCodec()),
		grpc.MaxRecvMsgSize(DefaultMaxRecvMsgSize),
		grpc.SharedWriteBuffer(true),
		grpc.InitialWindowSize(DefaultInitialWindowSize),
		grpc.InitialConnWindowSize(DefaultInitialConnWindowSize),
		grpc.WriteBufferSize(DefaultWriteBufferSize),
		grpc.MaxConcurrentStreams(DefaultMaxConcurrentStreams),
		grpc.ChainUnaryInterceptor(
			RecoveryInterceptor(logger),
			rpcLifecycleInterceptor(),
			UnaryInterceptor(logger),
		),
	}
}

// DefaultServerOptions returns ServerOptions with DefaultMaxInFlight.
func DefaultServerOptions(logger *slog.Logger) []grpc.ServerOption {
	return ServerOptions(logger, DefaultMaxInFlight)
}
