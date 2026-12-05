package service

import (
	"context"
	"errors"
	"testing"

	db "money-module/db/postgres/generated"
	"money-module/internal/repository"

	"github.com/jackc/pgx/v5/pgtype"
)

// countingAccountStore (a ReadAccount call counter) is defined in
// cached_stores_test.go and reused here.

// bankStoreStub satisfies BankDetailsStore; only GetAccountScope should be
// overridden by cachedBankStore, so it must never be called here.
type bankStoreStub struct{ scopeCalls int }

func (b *bankStoreStub) RecordAudit(context.Context, repository.AuditEntry) error { return nil }
func (b *bankStoreStub) GetAccountScope(context.Context, [16]byte) (repository.AccountScope, error) {
	b.scopeCalls++
	return repository.AccountScope{}, errors.New("inner GetAccountScope must not be called")
}
func (b *bankStoreStub) GetBankDetails(context.Context, [16]byte) (repository.EncryptedBankDetails, error) {
	return repository.EncryptedBankDetails{}, repository.ErrNotFound
}
func (b *bankStoreStub) CreateBankDetails(context.Context, repository.EncryptedBankDetails, repository.AuditEntry) error {
	return nil
}
func (b *bankStoreStub) UpdateBankDetails(context.Context, repository.EncryptedBankDetails, repository.AuditEntry) error {
	return nil
}
func (b *bankStoreStub) DeleteBankDetails(context.Context, [16]byte, repository.AuditEntry) error {
	return nil
}

func TestCachedBankStoreScopeUsesAccountCache(t *testing.T) {
	ctx := context.Background()
	id := testUUID(0x10)
	society := testUUID(0x50)

	counting := &countingAccountStore{fakeAccountStore: newFakeAccountStore()}
	acc := makeAccount(id, db.AccountTypeREAL, true) // archived REAL account
	acc.SocietyID = pgtype.UUID{Bytes: society, Valid: true}
	counting.accounts[id] = acc

	cached := NewCachedAccountStore(counting, 100)
	inner := &bankStoreStub{}
	bank := NewCachedBankStore(inner, cached)

	for i := 0; i < 3; i++ {
		scope, err := bank.GetAccountScope(ctx, id)
		if err != nil {
			t.Fatalf("GetAccountScope: %v", err)
		}
		if scope.Type != "REAL" || !scope.Archived || scope.SocietyID != society || !scope.HasSociety {
			t.Fatalf("scope mapped wrong: %+v", scope)
		}
	}
	if counting.reads != 1 {
		t.Fatalf("expected 1 Postgres read (then cache hits), got %d", counting.reads)
	}
	if inner.scopeCalls != 0 {
		t.Fatalf("inner GetAccountScope should never be called, got %d", inner.scopeCalls)
	}
}

func TestCachedBankStoreScopeNotFound(t *testing.T) {
	counting := &countingAccountStore{fakeAccountStore: newFakeAccountStore()}
	bank := NewCachedBankStore(&bankStoreStub{}, NewCachedAccountStore(counting, 100))
	_, err := bank.GetAccountScope(context.Background(), testUUID(0x99))
	if !errors.Is(err, repository.ErrNotFound) {
		t.Fatalf("expected repository.ErrNotFound, got %v", err)
	}
}
