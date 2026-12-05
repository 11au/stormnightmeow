package grpc

import (
	"context"
	"sync"
	"testing"
	"time"

	db "money-module/db/postgres/generated"
	"money-module/internal/repository"
	pb "warchest/protos/mm_pb"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	tb "github.com/tigerbeetle/tigerbeetle-go"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type handlerAccountStore struct {
	accounts map[[16]byte]db.Account
}

func newHandlerAccountStore() *handlerAccountStore {
	return &handlerAccountStore{accounts: make(map[[16]byte]db.Account)}
}

func (s *handlerAccountStore) CreateAccount(context.Context, db.CreateAccountParams) error {
	return nil
}

func (s *handlerAccountStore) ReadAccount(_ context.Context, id pgtype.UUID) (db.Account, error) {
	acc, ok := s.accounts[id.Bytes]
	if !ok {
		return db.Account{}, pgx.ErrNoRows
	}
	return acc, nil
}

func (s *handlerAccountStore) ArchiveAccount(context.Context, pgtype.UUID) error {
	return nil
}

type handlerTB struct {
	tb.Client
	mu sync.Mutex

	transferGate     chan struct{}
	transferRes      []tb.Transfer
	societyTransfers map[tb.Uint128][]tb.Transfer
	handlerReturned  chan struct{}
}

func (h *handlerTB) setTransferGate(ch chan struct{}) {
	h.mu.Lock()
	h.transferGate = ch
	h.mu.Unlock()
}

func (h *handlerTB) CreateAccounts([]tb.Account) ([]tb.CreateAccountResult, error) {
	return nil, nil
}

func (h *handlerTB) CreateTransfers([]tb.Transfer) ([]tb.CreateTransferResult, error) {
	return []tb.CreateTransferResult{{Status: tb.TransferCreated}}, nil
}

func (h *handlerTB) GetAccountTransfers(filter tb.AccountFilter) ([]tb.Transfer, error) {
	h.mu.Lock()
	gate := h.transferGate
	res := h.transferRes
	byAccount := h.societyTransfers
	h.mu.Unlock()

	if gate != nil {
		<-gate
	}
	if byAccount != nil {
		if transfers, ok := byAccount[filter.AccountID]; ok {
			if h.handlerReturned != nil {
				h.handlerReturned <- struct{}{}
			}
			return transfers, nil
		}
		if h.handlerReturned != nil {
			h.handlerReturned <- struct{}{}
		}
		return nil, nil
	}
	if h.handlerReturned != nil {
		h.handlerReturned <- struct{}{}
	}
	return res, nil
}

type handlerSocietyStore struct {
	societies map[[16]byte]repository.Society
	accounts  map[[16]byte][][16]byte
}

func (h *handlerSocietyStore) RecordAudit(context.Context, repository.AuditEntry) error {
	return nil
}

func (h *handlerSocietyStore) CreateSociety(context.Context, repository.Society, repository.AuditEntry) error {
	return nil
}

func (h *handlerSocietyStore) GetSociety(_ context.Context, id [16]byte) (repository.Society, error) {
	soc, ok := h.societies[id]
	if !ok {
		return repository.Society{}, repository.ErrNotFound
	}
	return soc, nil
}

func (h *handlerSocietyStore) ArchiveSociety(
	context.Context, [16]byte, repository.AuditEntry, repository.AuditEntry,
) (repository.Society, [][16]byte, error) {
	return repository.Society{}, nil, nil
}

func (h *handlerSocietyStore) ListSocietyAccountIDs(_ context.Context, id [16]byte) ([][16]byte, error) {
	return h.accounts[id], nil
}

func handlerUUID(last byte) [16]byte {
	return [16]byte{0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x47, 0x88, 0x89, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, last}
}

func pbFromUUID(id [16]byte) *pb.UUID {
	return &pb.UUID{Value: append([]byte(nil), id[:]...)}
}

func requireGRPCCode(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if status.Code(err) != want {
		t.Fatalf("status = %v (%v), want %v", status.Code(err), err, want)
	}
}

func waitQueueStat(
	t *testing.T,
	label string,
	deadline time.Time,
	poll func() (active, queued int),
	wantActive, wantQueued int,
) {
	t.Helper()
	for {
		active, queued := poll()
		if active == wantActive && queued == wantQueued {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: timed out; Stats() = (%d, %d), want (%d, %d)",
				label, active, queued, wantActive, wantQueued)
		}
		time.Sleep(time.Millisecond)
	}
}
