package grpc

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"money-module/internal/logging"
)

func TestRecoveryInterceptorContainsPanic(t *testing.T) {
	var logs bytes.Buffer
	rec := RecoveryInterceptor(logging.New(&logs, slog.LevelDebug))
	info := &grpc.UnaryServerInfo{FullMethod: "/money_module.MoneyModule/ReadAccount"}

	// A handler that panics with a value embedding caller-shaped data.
	resp, err := rec(context.Background(), nil, info, func(context.Context, any) (any, error) {
		panic("unsupported owner type: PLATFORM 12345678")
	})

	if resp != nil {
		t.Fatalf("expected nil response, got %v", resp)
	}
	if status.Code(err) != codes.Internal || status.Convert(err).Message() != internalMessage {
		t.Fatalf("client saw %v", err)
	}
	// The cause is logged (so operators can debug)...
	if !strings.Contains(logs.String(), "handler panic recovered") {
		t.Fatalf("panic not logged: %s", logs.String())
	}
	// ...but digit runs are still redacted by the logging handler.
	if strings.Contains(logs.String(), "12345678") {
		t.Fatalf("log leaks data: %s", logs.String())
	}
}

func TestRecoveryInterceptorKeepsServingAfterPanic(t *testing.T) {
	rec := RecoveryInterceptor(logging.New(&bytes.Buffer{}, slog.LevelError))
	info := &grpc.UnaryServerInfo{FullMethod: "/svc/M"}

	// First request panics; the interceptor must not re-panic.
	_, _ = rec(context.Background(), nil, info, func(context.Context, any) (any, error) {
		panic("boom")
	})
	// A subsequent request on the same server is served normally.
	resp, err := rec(context.Background(), nil, info, func(context.Context, any) (any, error) {
		return "ok", nil
	})
	if err != nil || resp != "ok" {
		t.Fatalf("server did not keep serving: resp=%v err=%v", resp, err)
	}
}

func TestRecoveryInterceptorPassesThroughNormalError(t *testing.T) {
	rec := RecoveryInterceptor(logging.New(&bytes.Buffer{}, slog.LevelError))
	info := &grpc.UnaryServerInfo{FullMethod: "/svc/M"}
	want := status.Error(codes.NotFound, "nope")
	_, err := rec(context.Background(), nil, info, func(context.Context, any) (any, error) {
		return nil, want
	})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("recovery altered a normal error: %v", err)
	}
}
