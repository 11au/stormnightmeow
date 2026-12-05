package grpc

import (
	"context"
	"testing"
	"time"

	db "money-module/db/postgres/generated"
	"money-module/internal/admission"
	"money-module/internal/repository"
	"money-module/internal/service"
	pb "warchest/protos/mm_pb"

	"github.com/jackc/pgx/v5/pgtype"
	tb "github.com/tigerbeetle/tigerbeetle-go"
	"google.golang.org/grpc/codes"
)

func TestHandlerHeavyReadQueues(t *testing.T) {
	ctx := context.Background()
	accountID := handlerUUID(0x01)
	societyID := handlerUUID(0x50)
	societyAccount := handlerUUID(0x60)

	ownerID := handlerUUID(0x99)
	store := newHandlerAccountStore()
	store.accounts[accountID] = db.Account{
		ID:          pgtype.UUID{Bytes: accountID, Valid: true},
		AccountType: db.NullAccountType{AccountType: db.AccountTypeREAL, Valid: true},
		OwnerType:   db.OwnerTypeUSER,
		OwnerID:     pgtype.UUID{Bytes: ownerID, Valid: true},
	}

	transferGate := make(chan struct{})
	tbClient := &handlerTB{
		transferRes: []tb.Transfer{{ID: tb.ToUint128(1)}},
	}
	tbClient.setTransferGate(transferGate)

	socStore := &handlerSocietyStore{
		societies: map[[16]byte]repository.Society{societyID: {ID: societyID}},
		accounts:  map[[16]byte][][16]byte{societyID: {societyAccount}},
	}
	socTB := &handlerTB{
		societyTransfers: map[tb.Uint128][]tb.Transfer{
			tb.BytesToUint128(societyAccount): {{ID: tb.ToUint128(99)}},
		},
	}

	handler := &MoneyModuleHandler{
		Svc: &service.MoneyModuleService{Tb: tbClient, Queries: store},
		Societies: &service.SocietyService{
			Store: socStore,
			Tb:    socTB,
		},
		TransferReadQueue: admission.New(1, 1, 0),
		SocietyReadQueue:  admission.New(1, 0, 0),
	}

	req := &pb.TransfersRequest{Id: pbFromUUID(accountID)}
	societyReq := &pb.SocietyTransfersRequest{SocietyId: pbFromUUID(societyID)}

	type rpcResult struct {
		err error
	}
	blocking := make(chan rpcResult, 1)
	go func() {
		_, err := handler.GetAccountTransfers(ctx, req)
		blocking <- rpcResult{err: err}
	}()

	deadline := time.Now().Add(2 * time.Second)
	waitQueueStat(t, "first transfer acquired queue", deadline, handler.TransferReadQueue.Stats, 1, 0)

	go func() {
		_, err := handler.GetAccountTransfers(ctx, req)
		blocking <- rpcResult{err: err}
	}()
	waitQueueStat(t, "second transfer waiter", deadline, handler.TransferReadQueue.Stats, 1, 1)

	_, err := handler.GetAccountTransfers(ctx, req)
	requireGRPCCode(t, err, codes.ResourceExhausted)

	readDone := make(chan error, 1)
	go func() {
		_, err := handler.ReadAccount(ctx, &pb.GetWalletDetailsRequest{Id: pbFromUUID(accountID)})
		readDone <- err
	}()
	select {
	case err := <-readDone:
		if err != nil {
			t.Fatalf("ReadAccount blocked or failed: %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("ReadAccount blocked behind transfer queue")
	}

	payDone := make(chan error, 1)
	go func() {
		_, err := handler.PayAccountFromRoot(ctx, &pb.RootPaymentRequest{
			NonRootId: pbFromUUID(accountID),
			Amount:    1,
		})
		payDone <- err
	}()
	select {
	case <-payDone:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("PayAccountFromRoot blocked behind transfer queue")
	}

	socDone := make(chan error, 1)
	go func() {
		_, err := handler.GetSocietyTransfers(ctx, societyReq)
		socDone <- err
	}()
	select {
	case err := <-socDone:
		if err != nil {
			t.Fatalf("GetSocietyTransfers on separate queue failed: %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatal("GetSocietyTransfers blocked on transfer queue")
	}

	close(transferGate)
	for i := 0; i < 2; i++ {
		select {
		case res := <-blocking:
			if res.err != nil {
				t.Fatalf("blocked transfer RPC: %v", res.err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("transfer RPC stuck after release")
		}
	}

	// Flood society queue: one holds gate again.
	societyGate := make(chan struct{})
	socTB.setTransferGate(societyGate)
	socBlocking := make(chan rpcResult, 1)
	go func() {
		_, err := handler.GetSocietyTransfers(ctx, societyReq)
		socBlocking <- rpcResult{err: err}
	}()
	deadline = time.Now().Add(2 * time.Second)
	waitQueueStat(t, "society transfer acquired queue", deadline, handler.SocietyReadQueue.Stats, 1, 0)

	_, err = handler.GetSocietyTransfers(ctx, societyReq)
	requireGRPCCode(t, err, codes.ResourceExhausted)

	transferOK := make(chan error, 1)
	go func() {
		pass := make(chan struct{})
		tbClient.setTransferGate(pass)
		close(pass)
		_, err := handler.GetAccountTransfers(ctx, req)
		transferOK <- err
	}()
	select {
	case err := <-transferOK:
		if err != nil {
			t.Fatalf("GetAccountTransfers should bypass full society queue: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("GetAccountTransfers blocked behind society queue")
	}

	// Invalid UUID must fail before queue when transfer queue is saturated.
	handler.TransferReadQueue = admission.New(1, 0, 0)
	_ = handler.TransferReadQueue.Acquire(ctx)
	defer handler.TransferReadQueue.Release()
	_, err = handler.GetAccountTransfers(ctx, &pb.TransfersRequest{Id: &pb.UUID{Value: []byte{1, 2, 3}}})
	requireGRPCCode(t, err, codes.InvalidArgument)
	if active, queued := handler.TransferReadQueue.Stats(); active != 1 || queued != 0 {
		t.Fatalf("invalid UUID must not enqueue: Stats() = (%d, %d)", active, queued)
	}

	close(societyGate)
	<-socBlocking
}
