package grpc

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"money-module/internal/banking"
	"money-module/internal/logging"
	"money-module/internal/requestctx"
	"money-module/internal/service"
)

var testInfo = &grpc.UnaryServerInfo{FullMethod: "/money_module.MoneyModule/CreateBankDetails"}

func run(
	t *testing.T,
	md metadata.MD,
	handler grpc.UnaryHandler,
) (error, string) {
	t.Helper()
	var logs bytes.Buffer
	interceptor := UnaryInterceptor(logging.New(&logs, slog.LevelDebug))
	ctx := metadata.NewIncomingContext(context.Background(), md)
	_, err := interceptor(ctx, nil, testInfo, handler)
	return err, logs.String()
}

func TestInterceptorHidesInternalErrors(t *testing.T) {
	err, logs := run(t, nil, func(context.Context, any) (any, error) {
		return nil, toStatusError(errors.New("insert failed: value 062000 / 12345678"))
	})
	if status.Code(err) != codes.Internal || status.Convert(err).Message() != internalMessage {
		t.Fatalf("client saw %v", err)
	}
	for _, leaked := range []string{"062000", "12345678"} {
		if strings.Contains(logs, leaked) {
			t.Fatalf("server log leaks %q: %s", leaked, logs)
		}
	}
	if !strings.Contains(logs, "insert failed") {
		t.Fatalf("cause should still be logged (redacted): %s", logs)
	}
}

func TestInterceptorRedactsOtherErrors(t *testing.T) {
	err, _ := run(t, nil, func(context.Context, any) (any, error) {
		return nil, status.Error(codes.InvalidArgument, "bad account 12345678")
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("code = %v", status.Code(err))
	}
	if strings.Contains(err.Error(), "12345678") {
		t.Fatalf("client error leaks value: %v", err)
	}
}

func TestInterceptorAttachesCaller(t *testing.T) {
	md := metadata.MD{
		requestctx.ActorHeader:   {"finance-pod"},
		requestctx.SocietyHeader: {"11223344-5566-4788-89aa-bbccddeeff01"},
	}
	var seen requestctx.Caller
	err, _ := run(t, md, func(ctx context.Context, _ any) (any, error) {
		seen = requestctx.CallerFrom(ctx)
		return "ok", nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if seen.Actor != "finance-pod" || !seen.Scoped || seen.SocietyID[0] != 0x11 {
		t.Fatalf("caller = %+v", seen)
	}
}

func TestInterceptorRejectsBadMetadata(t *testing.T) {
	for name, md := range map[string]metadata.MD{
		"bad society": {requestctx.SocietyHeader: {"not-a-uuid"}},
		"bad actor":   {requestctx.ActorHeader: {"has space"}},
	} {
		t.Run(name, func(t *testing.T) {
			called := false
			err, _ := run(t, md, func(context.Context, any) (any, error) {
				called = true
				return nil, nil
			})
			if status.Code(err) != codes.InvalidArgument || called {
				t.Fatalf("err=%v called=%v", err, called)
			}
		})
	}
}

func TestToStatusError(t *testing.T) {
	cases := []struct {
		err  error
		code codes.Code
	}{
		{&banking.ValidationError{Field: banking.FieldBSB, Reason: "x"}, codes.InvalidArgument},
		{banking.ErrCardData, codes.InvalidArgument},
		{service.ErrAccountNotFound, codes.NotFound},
		{service.ErrBankDetailsNotFound, codes.NotFound},
		{service.ErrBankDetailsExist, codes.AlreadyExists},
		{service.ErrNotRealAccount, codes.FailedPrecondition},
		{service.ErrSocietyArchived, codes.FailedPrecondition},
		{service.ErrSocietyScopeRequired, codes.PermissionDenied},
		{service.ErrBankDetailsDisabled, codes.Unavailable},
		{service.ErrUnimplemented, codes.Unimplemented},
		{errors.New("boom"), codes.Internal},
	}
	for _, tc := range cases {
		if got := status.Code(toStatusError(tc.err)); got != tc.code {
			t.Errorf("toStatusError(%v) = %v, want %v", tc.err, got, tc.code)
		}
	}
}
