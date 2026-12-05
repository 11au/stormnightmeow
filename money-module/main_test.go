package main

import (
	"context"
	"net"
	"testing"
	"time"

	pb "warchest/protos/mm_pb"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/stats"
)

// stuckReadServer's ReadAccount ignores ctx, like a TigerBeetle call that
// cannot be canceled.
type stuckReadServer struct {
	pb.UnimplementedMoneyModuleServer
	entered chan struct{}
	unblock chan struct{}
	exited  chan struct{}
}

func (s *stuckReadServer) ReadAccount(
	context.Context,
	*pb.GetWalletDetailsRequest,
) (*pb.WalletDetailsResponse, error) {
	defer close(s.exited)
	close(s.entered)
	<-s.unblock
	return &pb.WalletDetailsResponse{}, nil
}

type connEndObserver struct {
	ended chan struct{}
}

func (o *connEndObserver) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return ctx
}

func (o *connEndObserver) HandleRPC(context.Context, stats.RPCStats) {}

func (o *connEndObserver) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}

func (o *connEndObserver) HandleConn(_ context.Context, s stats.ConnStats) {
	if _, ok := s.(*stats.ConnEnd); !ok || s.IsClient() {
		return
	}
	select {
	case o.ended <- struct{}{}:
	default:
	}
}

func TestStopServerWithTimeout_DisconnectedClientStuckHandler(t *testing.T) {
	impl := &stuckReadServer{
		entered: make(chan struct{}),
		unblock: make(chan struct{}),
		exited:  make(chan struct{}),
	}
	connEnded := &connEndObserver{ended: make(chan struct{}, 1)}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(grpc.StatsHandler(connEnded))
	pb.RegisterMoneyModuleServer(srv, impl)
	serveDone := make(chan struct{})
	go func() {
		_ = srv.Serve(lis)
		close(serveDone)
	}()
	t.Cleanup(func() {
		close(impl.unblock)
		select {
		case <-impl.exited:
		case <-time.After(2 * time.Second):
			t.Error("stuck handler did not exit after unblock")
		}
		srv.Stop()
		select {
		case <-serveDone:
		case <-time.After(2 * time.Second):
			t.Error("Serve did not return after Stop")
		}
	})

	conn, err := grpc.NewClient(lis.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	client := pb.NewMoneyModuleClient(conn)
	callDone := make(chan error, 1)
	go func() {
		_, err := client.ReadAccount(context.Background(), &pb.GetWalletDetailsRequest{})
		callDone <- err
	}()
	select {
	case <-impl.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("handler was never entered")
	}

	_ = conn.Close()
	select {
	case <-connEnded.ended:
	case <-time.After(2 * time.Second):
		t.Fatal("server transport did not close after client disconnect")
	}
	select {
	case <-callDone:
	case <-time.After(2 * time.Second):
		t.Fatal("client call did not return after conn.Close")
	}
	// ConnEnd fires just before the server drops the conn from its set.
	time.Sleep(20 * time.Millisecond)

	stopped := make(chan bool, 1)
	go func() {
		stopped <- stopServerWithTimeout(srv, 50*time.Millisecond, 50*time.Millisecond, func() {})
	}()
	select {
	case timedOut := <-stopped:
		if !timedOut {
			t.Fatal("stopServerWithTimeout returned timedOut = false with a handler still stuck")
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("stopServerWithTimeout deadlocked with a disconnected client and a stuck handler")
	}
}

func startIdleServer(t *testing.T) *grpc.Server {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	pb.RegisterMoneyModuleServer(srv, &pb.UnimplementedMoneyModuleServer{})
	serveDone := make(chan struct{})
	go func() {
		_ = srv.Serve(lis)
		close(serveDone)
	}()
	t.Cleanup(func() {
		srv.Stop()
		select {
		case <-serveDone:
		case <-time.After(2 * time.Second):
			t.Error("Serve did not return after Stop")
		}
	})
	return srv
}

// A blocking cleanup stands in for pgxpool.Close waiting on a checked-out
// connection.
func TestStopServerWithTimeout_BlockingCleanupRespectsBudget(t *testing.T) {
	srv := startIdleServer(t)

	cleanupStarted := make(chan struct{})
	unblockCleanup := make(chan struct{})
	cleanupExited := make(chan struct{})
	t.Cleanup(func() {
		close(unblockCleanup)
		select {
		case <-cleanupExited:
		case <-time.After(2 * time.Second):
			t.Error("cleanup did not exit after unblock")
		}
	})
	cleanup := func() {
		defer close(cleanupExited)
		close(cleanupStarted)
		<-unblockCleanup
	}

	stopped := make(chan bool, 1)
	go func() {
		stopped <- stopServerWithTimeout(srv, 40*time.Millisecond, 40*time.Millisecond, cleanup)
	}()
	select {
	case timedOut := <-stopped:
		if !timedOut {
			t.Fatal("stopServerWithTimeout returned timedOut = false while cleanup was still blocked")
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("stopServerWithTimeout waited on a blocking cleanup past its budget")
	}
	select {
	case <-cleanupStarted:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("cleanup was never started")
	}
}

func TestStopServerWithTimeout_CleanPath(t *testing.T) {
	srv := startIdleServer(t)

	cleanupRan := make(chan struct{})
	stopped := make(chan bool, 1)
	go func() {
		stopped <- stopServerWithTimeout(srv, 200*time.Millisecond, 200*time.Millisecond, func() {
			close(cleanupRan)
		})
	}()
	select {
	case timedOut := <-stopped:
		if timedOut {
			t.Fatal("stopServerWithTimeout returned timedOut = true for an idle server and prompt cleanup")
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("stopServerWithTimeout did not return for an idle server")
	}
	select {
	case <-cleanupRan:
	default:
		t.Fatal("cleanup did not run before stopServerWithTimeout returned")
	}
}
