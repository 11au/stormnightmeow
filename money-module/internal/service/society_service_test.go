package service

import (
	"context"
	"errors"
	"testing"

	"money-module/internal/repository"

	tb "github.com/tigerbeetle/tigerbeetle-go"
)

type fakeSocietyStore struct {
	societies map[[16]byte]repository.Society
	accounts  map[[16]byte][][16]byte
	purged    map[[16]byte][][16]byte
	audits    []repository.AuditEntry
}

func newFakeSocietyStore() *fakeSocietyStore {
	return &fakeSocietyStore{
		societies: make(map[[16]byte]repository.Society),
		accounts:  make(map[[16]byte][][16]byte),
		purged:    make(map[[16]byte][][16]byte),
	}
}

func (f *fakeSocietyStore) RecordAudit(_ context.Context, e repository.AuditEntry) error {
	f.audits = append(f.audits, e)
	return nil
}

func (f *fakeSocietyStore) CreateSociety(_ context.Context, soc repository.Society, a repository.AuditEntry) error {
	if _, ok := f.societies[soc.ID]; ok {
		return repository.ErrAlreadyExists
	}
	f.societies[soc.ID] = soc
	f.audits = append(f.audits, a)
	return nil
}

func (f *fakeSocietyStore) GetSociety(_ context.Context, id [16]byte) (repository.Society, error) {
	soc, ok := f.societies[id]
	if !ok {
		return repository.Society{}, repository.ErrNotFound
	}
	return soc, nil
}

func (f *fakeSocietyStore) ArchiveSociety(
	_ context.Context,
	id [16]byte,
	a, purgeAudit repository.AuditEntry,
) (repository.Society, [][16]byte, error) {
	soc, ok := f.societies[id]
	if !ok {
		return repository.Society{}, nil, repository.ErrNotFound
	}
	soc.Archived = true
	f.societies[id] = soc
	purged := f.accounts[id]
	for _, accountID := range purged {
		e := purgeAudit
		e.ResourceID = accountID
		f.audits = append(f.audits, e)
	}
	f.purged[id] = purged
	f.audits = append(f.audits, a)
	return soc, purged, nil
}

func (f *fakeSocietyStore) ListSocietyAccountIDs(_ context.Context, id [16]byte) ([][16]byte, error) {
	return f.accounts[id], nil
}

func TestSocietyCreateRead(t *testing.T) {
	store := newFakeSocietyStore()
	id := testUUID(0x50)
	svc := &SocietyService{Store: store, NewID: fixedID(id)}
	ctx := context.Background()

	soc, err := svc.Create(ctx, "  UNSW   DevSoc ")
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if soc.ID != id || soc.Name != "UNSW DevSoc" {
		t.Fatalf("unexpected society: %+v", soc)
	}
	if a := store.audits[0]; a.Action != actionSocietyCreate || a.ResourceID != id {
		t.Fatalf("create not audited: %+v", a)
	}

	got, err := svc.Read(scopedCtx(id), id)
	if err != nil || got.Name != "UNSW DevSoc" {
		t.Fatalf("Read: %+v, %v", got, err)
	}
	if _, err := svc.Read(scopedCtx(testUUID(0x51)), id); !errors.Is(err, ErrSocietyNotFound) {
		t.Fatalf("other society must look like not found, got %v", err)
	}
	if _, err := svc.Read(ctx, testUUID(0x52)); !errors.Is(err, ErrSocietyNotFound) {
		t.Fatalf("expected ErrSocietyNotFound, got %v", err)
	}

	for _, bad := range []string{"", "   ", "bad\x00name"} {
		if _, err := svc.Create(ctx, bad); !errors.Is(err, ErrInvalidSocietyName) {
			t.Errorf("Create(%q): expected ErrInvalidSocietyName, got %v", bad, err)
		}
	}
}

func TestSocietyArchivePurgesBankDetails(t *testing.T) {
	store := newFakeSocietyStore()
	id := testUUID(0x50)
	store.societies[id] = repository.Society{ID: id, Name: "DevSoc"}
	store.accounts[id] = [][16]byte{testUUID(1), testUUID(2)}
	svc := &SocietyService{Store: store}

	soc, err := svc.Archive(scopedCtx(id), id)
	if err != nil || !soc.Archived {
		t.Fatalf("Archive: %+v, %v", soc, err)
	}
	purges := 0
	for _, a := range store.audits {
		if a.Action == actionBankPurge {
			purges++
		}
	}
	if purges != 2 {
		t.Fatalf("expected 2 purge audit entries, got %d", purges)
	}

	if _, err := svc.Archive(scopedCtx(testUUID(0x51)), id); !errors.Is(err, ErrSocietyNotFound) {
		t.Fatalf("foreign archive: expected ErrSocietyNotFound, got %v", err)
	}
}

func TestSocietyTransfers(t *testing.T) {
	store := newFakeSocietyStore()
	id := testUUID(0x50)
	store.societies[id] = repository.Society{ID: id}
	store.accounts[id] = [][16]byte{testUUID(1), testUUID(2)}

	older := tb.Transfer{ID: tb.ToUint128(1), Timestamp: 10}
	newer := tb.Transfer{ID: tb.ToUint128(2), Timestamp: 20}
	tbClient := &fakeTBClient{accountTransfersRes: []tb.Transfer{older, newer}}
	svc := &SocietyService{Store: store, Tb: tbClient}

	got, err := svc.Transfers(scopedCtx(id), id)
	if err != nil {
		t.Fatalf("Transfers: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("expected 2 deduplicated transfers, got %d", len(got))
	}
	if got[0].ID != newer.ID {
		t.Fatalf("expected newest first")
	}
	flags := tb.AccountFilterFlags{Debits: true, Credits: true, Reversed: true}.ToUint32()
	if tbClient.lastAccountFilter.Flags != flags {
		t.Fatalf("unexpected filter flags %d", tbClient.lastAccountFilter.Flags)
	}

	queried := map[tb.Uint128]bool{}
	for _, f := range tbClient.accountFilters {
		queried[f.AccountID] = true
	}
	if len(queried) != 2 || !queried[tb.BytesToUint128(testUUID(1))] || !queried[tb.BytesToUint128(testUUID(2))] {
		t.Fatalf("expected one lookup per society account, got %d", len(tbClient.accountFilters))
	}

	failing := &SocietyService{Store: store, Tb: &fakeTBClient{accountTransfersErr: errors.New("tb down")}}
	if _, err := failing.Transfers(context.Background(), id); err == nil {
		t.Fatal("a failed lookup must fail the request")
	}

	if _, err := svc.Transfers(scopedCtx(testUUID(0x51)), id); !errors.Is(err, ErrSocietyNotFound) {
		t.Fatalf("foreign transfers: expected ErrSocietyNotFound, got %v", err)
	}
	if _, err := svc.Transfers(context.Background(), testUUID(0x52)); !errors.Is(err, ErrSocietyNotFound) {
		t.Fatalf("unknown society: expected ErrSocietyNotFound, got %v", err)
	}

	svc.RequireSocietyScope = true
	if _, err := svc.Transfers(context.Background(), id); !errors.Is(err, ErrSocietyScopeRequired) {
		t.Fatalf("expected ErrSocietyScopeRequired, got %v", err)
	}
}
