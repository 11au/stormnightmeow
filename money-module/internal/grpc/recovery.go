package grpc

import (
	"context"
	"fmt"
	"log/slog"
	"runtime"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// RecoveryInterceptor catches a panic in any handler, logs the cause and a
// stack trace server-side (the message is redacted like all other logs), and
// returns a generic INTERNAL error for that one request. The process keeps
// serving every other request.
//
// It must be the OUTERMOST interceptor in the chain so it also contains a
// panic raised by an inner interceptor.
func RecoveryInterceptor(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (resp any, err error) {
		defer func() {
			if r := recover(); r != nil {
				stack := make([]byte, 8192)
				stack = stack[:runtime.Stack(stack, false)]
				// The panic value and stack can embed caller data; log them
				// through the redacting handler, never to the client.
				logger.ErrorContext(ctx, "handler panic recovered",
					"method", info.FullMethod,
					"panic", fmt.Sprintf("%v", r),
					"stack", string(stack),
				)
				resp = nil
				err = status.Error(codes.Internal, internalMessage)
			}
		}()
		return handler(ctx, req)
	}
}
