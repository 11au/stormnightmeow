package grpc

import (
	"context"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	db "money-module/db/postgres/generated"
	"money-module/internal/admission"
	"money-module/internal/service"
	pb "warchest/protos/mm_pb"

	"github.com/jackc/pgx/v5/pgtype"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
)

type readPauseConn struct {
	net.Conn
	armed   atomic.Bool
	unpause chan struct{}
}

func (c *readPauseConn) Read(p []byte) (int, error) {
	if c.armed.Load() {
		<-c.unpause
	}
	return c.Conn.Read(p)
}

type readPauseDialer struct {
	unpause chan struct{}
	mu      sync.Mutex
	live    []*readPauseConn
}

func (d *readPauseDialer) dial(ctx context.Context, addr string) (net.Conn, error) {
	var nd net.Dialer
	raw, err := nd.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	pc := &readPauseConn{Conn: raw, unpause: d.unpause}
	d.mu.Lock()
	d.live = append(d.live, pc)
	d.mu.Unlock()
	return pc, nil
}

func (d *readPauseDialer) arm() {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, c := range d.live {
		c.armed.Store(true)
	}
}

type rpcEndMethodKey struct{}

// rpcEndObserver signals ended each time gRPC emits a server-side *stats.End
// for method.
type rpcEndObserver struct {
	method string
	ended  chan struct{}
}

func (o *rpcEndObserver) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	return context.WithValue(ctx, rpcEndMethodKey{}, info.FullMethodName)
}

func (o *rpcEndObserver) HandleRPC(ctx context.Context, s stats.RPCStats) {
	end, ok := s.(*stats.End)
	if !ok || end.IsClient() {
		return
	}
	if method, _ := ctx.Value(rpcEndMethodKey{}).(string); method != o.method {
		return
	}
	select {
	case o.ended <- struct{}{}:
	default:
	}
}

func (o *rpcEndObserver) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}

func (o *rpcEndObserver) HandleConn(context.Context, stats.ConnStats) {}

// requireEventuallyOK retries call while it fails with ResourceExhausted,
// since permits are released asynchronously after the client sees a response.
func requireEventuallyOK(t *testing.T, label string, call func() error) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		err := call()
		if err == nil {
			return
		}
		if status.Code(err) != codes.ResourceExhausted || time.Now().After(deadline) {
			t.Fatalf("%s: %v", label, err)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestRPCReleaseBag_CancelBeforeBeginRejectsHandler(t *testing.T) {
	t.Run("cancel before begin", func(t *testing.T) {
		var releaseCount atomic.Int32
		bag := &rpcReleaseBag{}
		bag.add(func() { releaseCount.Add(1) })

		bag.releaseIfTapped()
		if releaseCount.Load() != 1 {
			t.Fatalf("release count = %d, want 1", releaseCount.Load())
		}

		bag.markRunning()
		if bag.running() {
			t.Fatal("bag.running() after releaseIfTapped + markRunning, want false")
		}

		ctx := context.WithValue(context.Background(), rpcReleaseBagKey{}, bag)
		ic := rpcLifecycleInterceptor()
		_, err := ic(ctx, nil, &grpc.UnaryServerInfo{}, func(context.Context, any) (any, error) {
			t.Fatal("handler must not run when bag was released before begin")
			return nil, nil
		})
		requireGRPCCode(t, err, codes.Canceled)
	})

	t.Run("normal begin then handler", func(t *testing.T) {
		bag := &rpcReleaseBag{}
		var releaseCount atomic.Int32
		bag.add(func() { releaseCount.Add(1) })

		bag.markRunning()
		if !bag.running() {
			t.Fatal("bag.running() after markRunning, want true")
		}
		bag.releaseIfTapped()
		if releaseCount.Load() != 0 {
			t.Fatalf("releaseIfTapped after markRunning should be no-op, count=%d", releaseCount.Load())
		}

		want := struct{ token int }{token: 42}
		ctx := context.WithValue(context.Background(), rpcReleaseBagKey{}, bag)
		resp, err := rpcLifecycleInterceptor()(ctx, nil, &grpc.UnaryServerInfo{}, func(context.Context, any) (any, error) {
			return want, nil
		})
		if err != nil {
			t.Fatalf("unexpected err: %v", err)
		}
		tr, ok := resp.(*trackedReply)
		if !ok {
			t.Fatalf("resp type = %T, want *trackedReply", resp)
		}
		if tr.msg != want {
			t.Fatal("trackedReply.msg mismatch")
		}
		if tr.bag != bag {
			t.Fatal("trackedReply.bag mismatch")
		}
	})
}

func TestRPCLifecycleHoldsPermitsThroughTransportSlowReaders(t *testing.T) {
	accountID := handlerUUID(0x01)
	ownerID := handlerUUID(0x99)
	store := newHandlerAccountStore()
	store.accounts[accountID] = db.Account{
		ID:          pgtype.UUID{Bytes: accountID, Valid: true},
		AccountType: db.NullAccountType{AccountType: db.AccountTypeREAL, Valid: true},
		OwnerType:   db.OwnerTypeUSER,
		OwnerID:     pgtype.UUID{Bytes: ownerID, Valid: true},
	}

	handlerReturned := make(chan struct{}, 2)
	transferQueue := admission.New(2, 0, 0)
	handler := &MoneyModuleHandler{
		Svc: &service.MoneyModuleService{
			Tb: &handlerTB{
				transferRes:     makeBenchTransfers(benchTransferCount),
				handlerReturned: handlerReturned,
			},
			Queries: store,
		},
		TransferReadQueue: transferQueue,
	}

	endObserver := &rpcEndObserver{
		method: pb.MoneyModule_GetAccountTransfers_FullMethodName,
		ended:  make(chan struct{}, 8),
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(append(
		ServerOptions(slog.New(slog.DiscardHandler), 2),
		grpc.StatsHandler(endObserver),
	)...)
	pb.RegisterMoneyModuleServer(srv, handler)
	go srv.Serve(lis)
	t.Cleanup(func() { srv.Stop() })

	addr := lis.Addr().String()
	req := &pb.TransfersRequest{Id: pbFromUUID(accountID)}
	readReq := &pb.GetWalletDetailsRequest{Id: pbFromUUID(accountID)}
	ctx := context.Background()

	dialer1 := &readPauseDialer{unpause: make(chan struct{})}
	dialer2 := &readPauseDialer{unpause: make(chan struct{})}
	var unpauseOnce sync.Once
	unpause := func() {
		unpauseOnce.Do(func() {
			close(dialer1.unpause)
			close(dialer2.unpause)
		})
	}
	t.Cleanup(unpause)

	clientOpts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithInitialWindowSize(DefaultInitialWindowSize),
		grpc.WithInitialConnWindowSize(DefaultInitialConnWindowSize),
		grpc.WithWriteBufferSize(DefaultWriteBufferSize),
	}

	conn1, err := grpc.NewClient(addr, append(clientOpts,
		grpc.WithContextDialer(dialer1.dial))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn1.Close() })
	conn2, err := grpc.NewClient(addr, append(clientOpts,
		grpc.WithContextDialer(dialer2.dial))...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn2.Close() })

	client1 := pb.NewMoneyModuleClient(conn1)
	client2 := pb.NewMoneyModuleClient(conn2)
	if _, err := client1.ReadAccount(ctx, readReq); err != nil {
		t.Fatalf("conn1 warmup ReadAccount: %v", err)
	}
	if _, err := client2.ReadAccount(ctx, readReq); err != nil {
		t.Fatalf("conn2 warmup ReadAccount: %v", err)
	}
	// Warmup permits are released after the client already has its response;
	// both stalled RPCs below need the whole in-flight budget of 2.
	time.Sleep(50 * time.Millisecond)

	dialer1.arm()
	dialer2.arm()

	stalled := make(chan error, 2)
	go func() {
		_, err := client1.GetAccountTransfers(ctx, req)
		stalled <- err
	}()
	go func() {
		_, err := client2.GetAccountTransfers(ctx, req)
		stalled <- err
	}()

	for i := 0; i < 2; i++ {
		select {
		case <-handlerReturned:
		case <-time.After(10 * time.Second):
			t.Fatalf("handler %d did not return before transport drain", i)
		}
	}
	// stats.End means both responses were marshaled and queued for the
	// transport, so the remaining hold is purely the slow client reads.
	for i := 0; i < 2; i++ {
		select {
		case <-endObserver.ended:
		case <-time.After(10 * time.Second):
			t.Fatalf("stats.End %d not emitted while readers are paused", i)
		}
	}

	time.Sleep(50 * time.Millisecond)
	if active, queued := transferQueue.Stats(); active != 2 || queued != 0 {
		t.Fatalf("permits recycled while writers blocked on slow readers: Stats() = (%d, %d), want (2, 0)",
			active, queued)
	}

	conn3, err := grpc.NewClient(addr, clientOpts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn3.Close() })
	client3 := pb.NewMoneyModuleClient(conn3)
	_, err = client3.GetAccountTransfers(ctx, req)
	requireGRPCCode(t, err, codes.ResourceExhausted)
	_, err = client3.ReadAccount(ctx, readReq)
	requireGRPCCode(t, err, codes.ResourceExhausted)

	unpause()

	for i := 0; i < 2; i++ {
		select {
		case err := <-stalled:
			if err != nil {
				t.Fatalf("stalled RPC %d failed: %v", i, err)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("stalled RPC %d did not finish after unpausing reads", i)
		}
	}

	waitQueueStat(t, "queue drained", time.Now().Add(5*time.Second), transferQueue.Stats, 0, 0)

	requireEventuallyOK(t, "third connection transfers after drain", func() error {
		_, err := client3.GetAccountTransfers(ctx, req)
		return err
	})
	requireEventuallyOK(t, "third connection read after drain", func() error {
		_, err := client3.ReadAccount(ctx, readReq)
		return err
	})
}

func TestRPCLifecycleHoldsPermitsWhenClientCancelsStuckHandler(t *testing.T) {
	accountID := handlerUUID(0x01)
	ownerID := handlerUUID(0x99)
	store := newHandlerAccountStore()
	store.accounts[accountID] = db.Account{
		ID:          pgtype.UUID{Bytes: accountID, Valid: true},
		AccountType: db.NullAccountType{AccountType: db.AccountTypeREAL, Valid: true},
		OwnerType:   db.OwnerTypeUSER,
		OwnerID:     pgtype.UUID{Bytes: ownerID, Valid: true},
	}

	// transferGate ignores ctx, like a TigerBeetle call that cannot be canceled.
	transferGate := make(chan struct{})
	var gateOnce sync.Once
	openGate := func() { gateOnce.Do(func() { close(transferGate) }) }
	t.Cleanup(openGate)

	transferQueue := admission.New(1, 0, 0)
	tbStub := &handlerTB{transferRes: makeBenchTransfers(4)}
	tbStub.setTransferGate(transferGate)
	handler := &MoneyModuleHandler{
		Svc: &service.MoneyModuleService{
			Tb:      tbStub,
			Queries: store,
		},
		TransferReadQueue: transferQueue,
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer(ServerOptions(slog.New(slog.NewTextHandler(io.Discard, nil)), 1)...)
	pb.RegisterMoneyModuleServer(srv, handler)
	go srv.Serve(lis)
	t.Cleanup(func() {
		openGate()
		srv.Stop()
	})

	conn, err := grpc.NewClient(lis.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	client := pb.NewMoneyModuleClient(conn)

	ctx := context.Background()
	req := &pb.TransfersRequest{Id: pbFromUUID(accountID)}
	readReq := &pb.GetWalletDetailsRequest{Id: pbFromUUID(accountID)}

	callCtx, cancel := context.WithCancel(ctx)
	t.Cleanup(cancel)
	stuck := make(chan error, 1)
	go func() {
		_, err := client.GetAccountTransfers(callCtx, req)
		stuck <- err
	}()

	waitQueueStat(t, "handler acquired transfer queue", time.Now().Add(2*time.Second),
		transferQueue.Stats, 1, 0)

	cancel()
	select {
	case err := <-stuck:
		requireGRPCCode(t, err, codes.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("client call did not return after cancel")
	}
	time.Sleep(50 * time.Millisecond)

	if active, queued := transferQueue.Stats(); active != 1 || queued != 0 {
		t.Fatalf("client cancel released permit while handler still blocked in TigerBeetle: Stats() = (%d, %d), want (1, 0)",
			active, queued)
	}

	shortCall := func(call func(context.Context) error) error {
		c, done := context.WithTimeout(ctx, 2*time.Second)
		defer done()
		return call(c)
	}
	err = shortCall(func(c context.Context) error {
		_, err := client.GetAccountTransfers(c, req)
		return err
	})
	requireGRPCCode(t, err, codes.ResourceExhausted)
	err = shortCall(func(c context.Context) error {
		_, err := client.ReadAccount(c, readReq)
		return err
	})
	requireGRPCCode(t, err, codes.ResourceExhausted)

	openGate()

	waitQueueStat(t, "queue drained after stuck handler returned", time.Now().Add(5*time.Second),
		transferQueue.Stats, 0, 0)

	requireEventuallyOK(t, "transfers after stuck handler returned", func() error {
		_, err := client.GetAccountTransfers(ctx, req)
		return err
	})
	requireEventuallyOK(t, "read after stuck handler returned", func() error {
		_, err := client.ReadAccount(ctx, readReq)
		return err
	})
}
