package grpc

import (
	"context"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "warchest/protos/mm_pb"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func TestServerOptions_UnknownMethodDoesNotLeakInFlightPermit(t *testing.T) {
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(ServerOptions(logger, 1)...)
	pb.RegisterMoneyModuleServer(srv, &createSocietyProbe{})
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient(lis.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	for i := 0; i < 3; i++ {
		deadline := time.Now().Add(2 * time.Second)
		for {
			callCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			err := conn.Invoke(callCtx, "/unknown.Svc/Method", &pb.CreateSocietyRequest{}, &pb.Society{})
			cancel()
			code := status.Code(err)
			if code == codes.Unimplemented {
				break
			}
			if code != codes.ResourceExhausted || time.Now().After(deadline) {
				t.Fatalf("unknown method call %d: status = %v (%v), want Unimplemented", i, code, err)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}

	client := pb.NewMoneyModuleClient(conn)
	requireEventuallyOK(t, "valid RPC after unknown method calls", func() error {
		_, err := client.CreateSociety(ctx, &pb.CreateSocietyRequest{Name: "DevSoc"})
		return err
	})
}

type createSocietyProbe struct {
	pb.UnimplementedMoneyModuleServer
	calls atomic.Int32

	// When gate is set, the first call closes entered and blocks on gate.
	entered chan struct{}
	gate    chan struct{}
}

func (p *createSocietyProbe) CreateSociety(context.Context, *pb.CreateSocietyRequest) (*pb.Society, error) {
	if p.calls.Add(1) == 1 && p.gate != nil {
		close(p.entered)
		<-p.gate
	}
	return &pb.Society{}, nil
}

func startProbeServer(t *testing.T, opts []grpc.ServerOption, impl pb.MoneyModuleServer) pb.MoneyModuleClient {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(opts...)
	pb.RegisterMoneyModuleServer(srv, impl)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)

	conn, err := grpc.NewClient(lis.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return pb.NewMoneyModuleClient(conn)
}

func TestServerOptions_PreDecodeAndMaxRecvMsgSize(t *testing.T) {
	logger := slog.New(slog.DiscardHandler)
	small := &pb.CreateSocietyRequest{Name: "DevSoc"}

	t.Run("DefaultServerOptions rejects oversized message before handler", func(t *testing.T) {
		ctx := context.Background()
		probe := &createSocietyProbe{}
		client := startProbeServer(t, DefaultServerOptions(logger), probe)

		_, err := client.CreateSociety(ctx, &pb.CreateSocietyRequest{
			Name: strings.Repeat("a", DefaultMaxRecvMsgSize+1024),
		})
		requireGRPCCode(t, err, codes.ResourceExhausted)
		if n := probe.calls.Load(); n != 0 {
			t.Fatalf("handler invoked %d times for oversized message, want 0", n)
		}

		if _, err := client.CreateSociety(ctx, small); err != nil {
			t.Fatalf("small CreateSociety after oversized rejection: %v", err)
		}
		if n := probe.calls.Load(); n != 1 {
			t.Fatalf("handler calls = %d, want 1", n)
		}
	})

	t.Run("ServerOptions in-flight cap rejects before decode", func(t *testing.T) {
		ctx := context.Background()
		probe := &createSocietyProbe{entered: make(chan struct{}), gate: make(chan struct{})}
		client := startProbeServer(t, ServerOptions(logger, 1), probe)
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(probe.gate) }) }
		t.Cleanup(release)

		first := make(chan error, 1)
		go func() {
			_, err := client.CreateSociety(ctx, small)
			first <- err
		}()
		select {
		case <-probe.entered:
		case <-time.After(2 * time.Second):
			t.Fatal("first CreateSociety never reached the handler")
		}

		for _, name := range []string{"DevSoc", strings.Repeat("b", DefaultMaxRecvMsgSize/2)} {
			callCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			_, err := client.CreateSociety(callCtx, &pb.CreateSocietyRequest{Name: name})
			cancel()
			requireGRPCCode(t, err, codes.ResourceExhausted)
		}
		if n := probe.calls.Load(); n != 1 {
			t.Fatalf("handler invoked %d times while in-flight cap was full, want 1", n)
		}

		release()
		select {
		case err := <-first:
			if err != nil {
				t.Fatalf("blocked CreateSociety: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("blocked CreateSociety did not finish after release")
		}

		requireEventuallyOK(t, "CreateSociety after in-flight permit released", func() error {
			_, err := client.CreateSociety(ctx, small)
			return err
		})
		if n := probe.calls.Load(); n != 2 {
			t.Fatalf("handler calls = %d, want 2", n)
		}
	})
}
