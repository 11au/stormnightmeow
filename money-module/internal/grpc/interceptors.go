package grpc

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"money-module/internal/logging"
	"money-module/internal/requestctx"
)

// UnaryInterceptor attaches the caller identity to the request context and
// keeps sensitive data out of logs and error responses:
//
//   - Request and response bodies are never logged; only method, status
//     code, duration and actor.
//   - Internal/Unknown errors reach the client as a generic message; the
//     cause is logged server-side after redaction.
//   - Every other error message is redacted before it leaves the server, as
//     a backstop in case a message ever embeds a submitted value.
func UnaryInterceptor(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(
		ctx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		start := time.Now()

		caller, err := callerFromMetadata(ctx)
		if err != nil {
			logger.WarnContext(ctx, "rejected request metadata",
				"method", info.FullMethod,
				"code", codes.InvalidArgument.String(),
			)
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}
		ctx = requestctx.WithCaller(ctx, caller)

		resp, err := handler(ctx, req)

		code := status.Code(err)
		attrs := []any{
			"method", info.FullMethod,
			"code", code.String(),
			"duration_ms", time.Since(start).Milliseconds(),
			"actor", caller.Actor,
		}
		switch code {
		case codes.OK:
			logger.DebugContext(ctx, "rpc", attrs...)
			return resp, nil
		case codes.Internal, codes.Unknown, codes.DataLoss:
			logger.ErrorContext(ctx, "rpc failed", append(attrs, "err", err)...)
			return nil, status.Error(code, internalMessage)
		default:
			logger.InfoContext(ctx, "rpc rejected", attrs...)
			return nil, status.Error(code, logging.RedactText(status.Convert(err).Message()))
		}
	}
}

func callerFromMetadata(ctx context.Context) (requestctx.Caller, error) {
	md, _ := metadata.FromIncomingContext(ctx)

	actor, err := requestctx.ParseActor(firstValue(md, requestctx.ActorHeader))
	if err != nil {
		return requestctx.Caller{}, err
	}
	caller := requestctx.Caller{Actor: actor}

	if raw := firstValue(md, requestctx.SocietyHeader); raw != "" {
		society, err := requestctx.ParseUUID(raw)
		if err != nil {
			return requestctx.Caller{}, errors.New(
				requestctx.SocietyHeader + ": " + err.Error(),
			)
		}
		caller.SocietyID, caller.Scoped = society, true
	}
	return caller, nil
}

func firstValue(md metadata.MD, key string) string {
	if values := md.Get(key); len(values) > 0 {
		return values[0]
	}
	return ""
}

// TrafficSummaryInterceptor counts handled RPCs with lock-free atomics and
// logs a single summary line every interval whenever traffic occurred.
func TrafficSummaryInterceptor(ctx context.Context, logger *slog.Logger, interval time.Duration) grpc.UnaryServerInterceptor {
	var total, okCount, errCount atomic.Int64

	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		var lastTotal, lastOK, lastErr int64
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				curTotal := total.Load()
				curOK := okCount.Load()
				curErr := errCount.Load()
				deltaTotal := curTotal - lastTotal
				if deltaTotal > 0 {
					logger.Info("rpc traffic summary",
						"window_rpcs", deltaTotal,
						"window_ok", curOK-lastOK,
						"window_errors", curErr-lastErr,
						"total_rpcs", curTotal,
					)
					lastTotal, lastOK, lastErr = curTotal, curOK, curErr
				}
			}
		}
	}()

	return func(
		reqCtx context.Context,
		req any,
		info *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (any, error) {
		resp, err := handler(reqCtx, req)
		total.Add(1)
		if err != nil {
			errCount.Add(1)
		} else {
			okCount.Add(1)
		}
		return resp, err
	}
}
