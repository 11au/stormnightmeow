package service

import (
	"context"
	"errors"
	"testing"

	db "money-module/db/postgres/generated"
	constants "money-module/internal/config"
	"money-module/internal/repository"
	pb "warchest/protos/mm_pb"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	tb "github.com/tigerbeetle/tigerbeetle-go"
)

// countingAccountStore counts the reads that reach "Postgres".
type countingAccountStore struct {
	*fakeAccountStore
	reads int
}

func (c *countingAccountStore) ReadAccount(ctx context.Context, id pgtype.UUID) (db.Account, error) {
	c.reads++
	return c.fakeAccountStore.ReadAccount(ctx, id)
}

func newCountingStore() *countingAccountStore {
	return &countingAccountStore{fakeAccountStore: newFakeAccountStore()}
}

func pgID(id [16]byte) pgtype.UUID { return pgtype.UUID{Bytes: id, Valid: true} }

func TestCachedAccountStoreServesRepeatReadsFromMemory(t *testing.T) {
	ctx := context.Background()
	id := testUUID(1)
	inner := newCountingStore()
	inner.accounts[id] = makeAccount(id, db.AccountTypeREAL, false)
	store := NewCachedAccountStore(inner, 10)

	for i := 0; i < 5; i++ {
		acc, err := store.ReadAccount(ctx, pgID(id))
		if err != nil || acc.AccountName != "test-account" {
			t.Fatalf("read %d: %+v, %v", i, acc, err)
		}
	}
	if inner.reads != 1 {
		t.Fatalf("expected 1 Postgres read, got %d", inner.reads)
	}
}

func TestCachedAccountStoreDoesNotCacheMisses(t *testing.T) {
	ctx := context.Background()
	id := testUUID(1)
	inner := newCountingStore()
	store := NewCachedAccountStore(inner, 10)

	if _, err := store.ReadAccount(ctx, pgID(id)); !errors.Is(err, pgx.ErrNoRows) {
		t.Fatalf("expected ErrNoRows, got %v", err)
	}
	inner.accounts[id] = makeAccount(id, db.AccountTypeREAL, false) // created by someone else
	if _, err := store.ReadAccount(ctx, pgID(id)); err != nil {
		t.Fatalf("account created after a miss must be visible: %v", err)
	}
}

func TestCachedAccountStoreWritesThrough(t *testing.T) {
	ctx := context.Background()
	id, owner, society := testUUID(1), testUUID(0x99), testUUID(0x50)
	inner := newCountingStore()
	store := NewCachedAccountStore(inner, 10)

	err := store.CreateAccount(ctx, db.CreateAccountParams{
		ID:          pgID(id),
		AccountType: db.NullAccountType{AccountType: db.AccountTypeREAL, Valid: true},
		AccountName: "Main",
		OwnerType:   db.OwnerTypeUSER,
		OwnerID:     pgID(owner),
		SocietyID:   pgID(society),
	})
	if err != nil {
		t.Fatal(err)
	}
	acc, err := store.ReadAccount(ctx, pgID(id))
	if err != nil || acc.AccountName != "Main" || acc.SocietyID.Bytes != society || acc.ArchivedAt.Valid {
		t.Fatalf("read after create: %+v, %v", acc, err)
	}
	if inner.reads != 0 {
		t.Fatalf("read after create should be served from the cache, got %d reads", inner.reads)
	}

	if err := store.ArchiveAccount(ctx, pgID(id)); err != nil {
		t.Fatal(err)
	}
	acc, _ = store.ReadAccount(ctx, pgID(id))
	if !acc.ArchivedAt.Valid {
		t.Fatal("archive must be visible through the cache immediately")
	}
	if !inner.accounts[id].ArchivedAt.Valid {
		t.Fatal("archive must reach Postgres")
	}
	if inner.reads != 0 {
		t.Fatalf("expected no Postgres reads, got %d", inner.reads)
	}
}

func TestCachedAccountStoreFailedWritesDropEntry(t *testing.T) {
	ctx := context.Background()
	id := testUUID(1)
	inner := newCountingStore()
	inner.accounts[id] = makeAccount(id, db.AccountTypeREAL, false)
	store := NewCachedAccountStore(inner, 10)
	_, _ = store.ReadAccount(ctx, pgID(id)) // warm

	inner.archiveErr = errors.New("connection reset")
	if err := store.ArchiveAccount(ctx, pgID(id)); err == nil {
		t.Fatal("expected error")
	}
	_, _ = store.ReadAccount(ctx, pgID(id))
	if inner.reads != 2 {
		t.Fatalf("after a failed write the next read must go to Postgres; reads=%d", inner.reads)
	}
}

func TestPaymentsReadValidationFromCache(t *testing.T) {
	ctx := context.Background()
	account, budget := testUUID(1), testUUID(2)
	inner := newCountingStore()
	seedLiquidityPools(inner.fakeAccountStore)
	inner.accounts[account] = makeAccount(account, db.AccountTypeREAL, false)
	inner.accounts[budget] = makeAccount(budget, db.AccountTypeVIRTUAL, false)

	tbClient := &fakeTBClient{createTransfersRes: tbResults(tb.TransferCreated, tb.TransferCreated)}
	svc := MoneyModuleService{Tb: tbClient, Queries: NewCachedAccountStore(inner, 10)}

	for i := 0; i < 10; i++ {
		if _, status, err := svc.AccountToBudget(ctx, account, budget, 5); err != nil {
			t.Fatalf("payment %d: %s %v", i, status, err)
		}
	}
	// 4 distinct rows (payer, payee, two pools), each read from Postgres once.
	if inner.reads != 4 {
		t.Fatalf("expected 4 Postgres reads for 10 payments, got %d", inner.reads)
	}
}

func TestWarmSystemAccounts(t *testing.T) {
	ctx := context.Background()
	inner := newCountingStore()
	svc := MoneyModuleService{Queries: NewCachedAccountStore(inner, 10)}
	if err := svc.WarmSystemAccounts(ctx); err == nil {
		t.Fatal("missing system accounts must be reported")
	}

	seedLiquidityPools(inner.fakeAccountStore)
	world := constants.GetRealLedgerWorldBookId().Bytes()
	inner.accounts[world] = makeAccount(world, db.AccountTypeREAL, false)
	if err := svc.WarmSystemAccounts(ctx); err != nil {
		t.Fatalf("WarmSystemAccounts: %v", err)
	}
	reads := inner.reads
	if _, err := svc.queries().ReadAccount(ctx, pgID(world)); err != nil || inner.reads != reads {
		t.Fatal("system accounts should be served from the cache after warm-up")
	}
}

// countingSocietyStore counts GetSociety calls that reach "Postgres".
type countingSocietyStore struct {
	*fakeSocietyStore
	reads     int
	listReads int
}

func (c *countingSocietyStore) GetSociety(ctx context.Context, id [16]byte) (repository.Society, error) {
	c.reads++
	return c.fakeSocietyStore.GetSociety(ctx, id)
}

func (c *countingSocietyStore) ListSocietyAccountIDs(ctx context.Context, id [16]byte) ([][16]byte, error) {
	c.listReads++
	return c.fakeSocietyStore.ListSocietyAccountIDs(ctx, id)
}

func TestCachedSocietyStore(t *testing.T) {
	ctx := context.Background()
	id := testUUID(0x50)
	inner := &countingSocietyStore{fakeSocietyStore: newFakeSocietyStore()}
	store := NewCachedSocietyStore(inner, 10)

	if err := store.CreateSociety(ctx, repository.Society{ID: id, Name: "DevSoc"}, repository.AuditEntry{}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		soc, err := store.GetSociety(ctx, id)
		if err != nil || soc.Name != "DevSoc" || soc.Archived {
			t.Fatalf("GetSociety: %+v, %v", soc, err)
		}
	}
	if inner.reads != 0 {
		t.Fatalf("expected reads from cache, got %d", inner.reads)
	}

	if _, _, err := store.ArchiveSociety(ctx, id, repository.AuditEntry{}, repository.AuditEntry{}); err != nil {
		t.Fatal(err)
	}
	if soc, _ := store.GetSociety(ctx, id); !soc.Archived {
		t.Fatal("archive must be visible through the cache immediately")
	}

	// Wallet creation sees the archived society through the shared cache.
	svc := MoneyModuleService{
		Tb: &fakeTBClient{}, Queries: newFakeAccountStore(), Societies: store,
	}
	_, err := svc.CreateWallet(ctx, NewWallet{
		Name: "x", OwnerType: pb.OwnerType_USER, OwnerID: testUUID(0x99),
		SocietyID: id, HasSociety: true,
	})
	if !errors.Is(err, ErrSocietyArchived) {
		t.Fatalf("expected ErrSocietyArchived, got %v", err)
	}
}

func TestCachedSocietyAccountIDsWriteThrough(t *testing.T) {
	ctx := context.Background()
	socID, acc1, acc2, owner := testUUID(0x50), testUUID(1), testUUID(2), testUUID(0x99)

	innerSoc := &countingSocietyStore{fakeSocietyStore: newFakeSocietyStore()}
	societies := NewCachedSocietyStore(innerSoc, 10)
	index := societies.(SocietyAccountIndex)

	innerAcc := newCountingStore()
	accounts := NewCachedAccountStoreWithSocietyIndex(innerAcc, 10, index)

	if err := societies.CreateSociety(ctx, repository.Society{ID: socID, Name: "DevSoc"}, repository.AuditEntry{}); err != nil {
		t.Fatal(err)
	}
	// Newly created society caches empty account list without hitting Postgres.
	ids, err := societies.ListSocietyAccountIDs(ctx, socID)
	if err != nil || len(ids) != 0 || innerSoc.listReads != 0 {
		t.Fatalf("empty society list = (%v, %v, listReads=%d)", ids, err, innerSoc.listReads)
	}

	// Creating an account in the society updates the cached account list.
	if err := accounts.CreateAccount(ctx, db.CreateAccountParams{
		ID:          pgID(acc1),
		AccountType: db.NullAccountType{AccountType: db.AccountTypeREAL, Valid: true},
		AccountName: "Main",
		OwnerType:   db.OwnerTypeUSER,
		OwnerID:     pgID(owner),
		SocietyID:   pgID(socID),
	}); err != nil {
		t.Fatal(err)
	}
	ids, err = societies.ListSocietyAccountIDs(ctx, socID)
	if err != nil || len(ids) != 1 || ids[0] != acc1 || innerSoc.listReads != 0 {
		t.Fatalf("after create = (%v, %v, listReads=%d)", ids, err, innerSoc.listReads)
	}

	// A failed CreateAccount invalidates the cached list so the next read hits Postgres.
	innerAcc.createErr = errors.New("connection reset")
	if err := accounts.CreateAccount(ctx, db.CreateAccountParams{
		ID:          pgID(acc2),
		AccountType: db.NullAccountType{AccountType: db.AccountTypeREAL, Valid: true},
		AccountName: "Backup",
		OwnerType:   db.OwnerTypeUSER,
		OwnerID:     pgID(owner),
		SocietyID:   pgID(socID),
	}); err == nil {
		t.Fatal("expected create error")
	}
	innerSoc.accounts[socID] = [][16]byte{acc1}
	ids, err = societies.ListSocietyAccountIDs(ctx, socID)
	if err != nil || len(ids) != 1 || ids[0] != acc1 || innerSoc.listReads != 1 {
		t.Fatalf("after failed create = (%v, %v, listReads=%d)", ids, err, innerSoc.listReads)
	}
}
