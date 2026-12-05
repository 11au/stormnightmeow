package service

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"testing"

	"money-module/internal/banking"
	"money-module/internal/repository"
	"money-module/internal/requestctx"
	"money-module/internal/security/fieldcrypt"
)

// fakeBankStore keeps rows in memory and mimics the store's transactional
// contract: a mutation's audit entry is only kept when the mutation lands.
type fakeBankStore struct {
	scopes   map[[16]byte]repository.AccountScope
	rows     map[[16]byte]repository.EncryptedBankDetails
	audits   []repository.AuditEntry
	auditErr error
}

func newFakeBankStore() *fakeBankStore {
	return &fakeBankStore{
		scopes: make(map[[16]byte]repository.AccountScope),
		rows:   make(map[[16]byte]repository.EncryptedBankDetails),
	}
}

func (f *fakeBankStore) RecordAudit(_ context.Context, e repository.AuditEntry) error {
	if f.auditErr != nil {
		return f.auditErr
	}
	f.audits = append(f.audits, e)
	return nil
}

func (f *fakeBankStore) GetAccountScope(_ context.Context, id [16]byte) (repository.AccountScope, error) {
	scope, ok := f.scopes[id]
	if !ok {
		return repository.AccountScope{}, repository.ErrNotFound
	}
	return scope, nil
}

func (f *fakeBankStore) GetBankDetails(_ context.Context, id [16]byte) (repository.EncryptedBankDetails, error) {
	rec, ok := f.rows[id]
	if !ok {
		return repository.EncryptedBankDetails{}, repository.ErrNotFound
	}
	return rec, nil
}

func (f *fakeBankStore) CreateBankDetails(ctx context.Context, rec repository.EncryptedBankDetails, a repository.AuditEntry) error {
	if _, ok := f.rows[rec.AccountID]; ok {
		return repository.ErrAlreadyExists
	}
	if err := f.RecordAudit(ctx, a); err != nil {
		return err
	}
	f.rows[rec.AccountID] = rec
	return nil
}

func (f *fakeBankStore) UpdateBankDetails(ctx context.Context, rec repository.EncryptedBankDetails, a repository.AuditEntry) error {
	if _, ok := f.rows[rec.AccountID]; !ok {
		return repository.ErrNotFound
	}
	if err := f.RecordAudit(ctx, a); err != nil {
		return err
	}
	f.rows[rec.AccountID] = rec
	return nil
}

func (f *fakeBankStore) DeleteBankDetails(ctx context.Context, id [16]byte, a repository.AuditEntry) error {
	if _, ok := f.rows[id]; !ok {
		return repository.ErrNotFound
	}
	if err := f.RecordAudit(ctx, a); err != nil {
		return err
	}
	delete(f.rows, id)
	return nil
}

func (f *fakeBankStore) lastAudit(t *testing.T) repository.AuditEntry {
	t.Helper()
	if len(f.audits) == 0 {
		t.Fatal("no audit entry recorded")
	}
	return f.audits[len(f.audits)-1]
}

func newTestBankCipher(t *testing.T) *fieldcrypt.Cipher {
	t.Helper()
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		t.Fatal(err)
	}
	c, err := fieldcrypt.New(key)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

var (
	bankAccountID = testUUID(0x10)
	bankSociety   = testUUID(0x50)
	otherSociety  = testUUID(0x51)
)

func newBankService(t *testing.T) (*BankDetailsService, *fakeBankStore) {
	t.Helper()
	store := newFakeBankStore()
	store.scopes[bankAccountID] = repository.AccountScope{
		ID: bankAccountID, Type: "REAL", SocietyID: bankSociety, HasSociety: true,
	}
	return &BankDetailsService{Store: store, Cipher: newTestBankCipher(t)}, store
}

func scopedCtx(society [16]byte) context.Context {
	return requestctx.WithCaller(context.Background(),
		requestctx.Caller{Actor: "finance-pod", SocietyID: society, Scoped: true})
}

func TestBankDetailsCreateEncryptsAndMasks(t *testing.T) {
	svc, store := newBankService(t)
	ctx := scopedCtx(bankSociety)

	got, err := svc.Create(ctx, bankAccountID, "062-000", "12345678", " Jane  Citizen ")
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if got.BSB != "062-000" || got.MaskedAccountNumber != "****5678" || got.AccountHolderName != "Jane Citizen" {
		t.Fatalf("unexpected response: %+v", got)
	}

	row := store.rows[bankAccountID]
	for _, plain := range []string{"062-000", "062000", "12345678", "Jane Citizen"} {
		for _, col := range [][]byte{row.BSB, row.AccountNumber, row.AccountHolderName} {
			if bytes.Contains(col, []byte(plain)) {
				t.Fatalf("stored column contains plaintext %q", plain)
			}
		}
	}
	storedBSB, err := svc.Cipher.OpenString(row.BSB, columnAAD("bsb", bankAccountID))
	if err != nil {
		t.Fatalf("decrypt stored bsb: %v", err)
	}
	if storedBSB != "062-000" {
		t.Fatalf("stored bsb = %q, want %q", storedBSB, "062-000")
	}
	if row.MaskedAccountNumber != "****5678" {
		t.Fatalf("masked column = %q", row.MaskedAccountNumber)
	}

	a := store.lastAudit(t)
	if a.Action != actionBankCreate || a.Outcome != repository.OutcomeSuccess ||
		a.Actor != "finance-pod" || a.ResourceID != bankAccountID || a.SocietyID != bankSociety {
		t.Fatalf("unexpected audit entry: %+v", a)
	}
}

func TestBankDetailsCiphertextIsBoundToAccount(t *testing.T) {
	svc, store := newBankService(t)
	ctx := context.Background()
	if _, err := svc.Create(ctx, bankAccountID, "062000", "12345678", "Jane"); err != nil {
		t.Fatal(err)
	}
	// Copy the row to another account: decryption must fail, not leak.
	other := testUUID(0x11)
	store.scopes[other] = repository.AccountScope{ID: other, Type: "REAL", SocietyID: bankSociety, HasSociety: true}
	moved := store.rows[bankAccountID]
	moved.AccountID = other
	store.rows[other] = moved

	if _, err := svc.Read(ctx, other); err == nil {
		t.Fatal("ciphertext moved to another row must not decrypt")
	}
	if a := store.lastAudit(t); a.Outcome != repository.OutcomeError {
		t.Fatalf("expected ERROR audit, got %+v", a)
	}
}

func TestBankDetailsReadUpdatePurge(t *testing.T) {
	svc, store := newBankService(t)
	ctx := scopedCtx(bankSociety)
	if _, err := svc.Create(ctx, bankAccountID, "062000", "123456789", "Jane"); err != nil {
		t.Fatal(err)
	}

	got, err := svc.Read(ctx, bankAccountID)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if got.BSB != "062-000" || got.MaskedAccountNumber != "****6789" || got.AccountHolderName != "Jane" {
		t.Fatalf("unexpected read: %+v", got)
	}
	if a := store.lastAudit(t); a.Action != actionBankRead || a.Outcome != repository.OutcomeSuccess {
		t.Fatalf("read not audited: %+v", a)
	}

	got, err = svc.Update(ctx, bankAccountID, "733-000", "654321", "Jane Doe")
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
	if got.BSB != "733-000" || got.MaskedAccountNumber != "****321" || got.AccountHolderName != "Jane Doe" {
		t.Fatalf("unexpected update: %+v", got)
	}

	if err := svc.Purge(ctx, bankAccountID); err != nil {
		t.Fatalf("Purge: %v", err)
	}
	if _, ok := store.rows[bankAccountID]; ok {
		t.Fatal("purge must hard-delete the row")
	}
	if a := store.lastAudit(t); a.Action != actionBankPurge || a.Outcome != repository.OutcomeSuccess {
		t.Fatalf("purge not audited: %+v", a)
	}
	if _, err := svc.Read(ctx, bankAccountID); !errors.Is(err, ErrBankDetailsNotFound) {
		t.Fatalf("expected ErrBankDetailsNotFound after purge, got %v", err)
	}
}

func TestBankDetailsSocietyIsolation(t *testing.T) {
	svc, store := newBankService(t)
	if _, err := svc.Create(scopedCtx(bankSociety), bankAccountID, "062000", "12345678", "Jane"); err != nil {
		t.Fatal(err)
	}
	foreign := scopedCtx(otherSociety)

	if _, err := svc.Read(foreign, bankAccountID); !errors.Is(err, ErrAccountNotFound) {
		t.Fatalf("read from other society: expected ErrAccountNotFound, got %v", err)
	}
	if a := store.lastAudit(t); a.Outcome != repository.OutcomeDenied || a.SocietyID != otherSociety {
		t.Fatalf("denial not audited: %+v", a)
	}
	if _, err := svc.Update(foreign, bankAccountID, "062000", "87654321", "Mallory"); !errors.Is(err, ErrAccountNotFound) {
		t.Fatalf("update from other society: expected ErrAccountNotFound, got %v", err)
	}
	if err := svc.Purge(foreign, bankAccountID); !errors.Is(err, ErrAccountNotFound) {
		t.Fatalf("purge from other society: expected ErrAccountNotFound, got %v", err)
	}
	if _, ok := store.rows[bankAccountID]; !ok {
		t.Fatal("foreign purge must not delete")
	}
}

func TestBankDetailsRequireSocietyScope(t *testing.T) {
	svc, _ := newBankService(t)
	svc.RequireSocietyScope = true
	if _, err := svc.Create(context.Background(), bankAccountID, "062000", "12345678", "Jane"); !errors.Is(err, ErrSocietyScopeRequired) {
		t.Fatalf("expected ErrSocietyScopeRequired, got %v", err)
	}
	if _, err := svc.Create(scopedCtx(bankSociety), bankAccountID, "062000", "12345678", "Jane"); err != nil {
		t.Fatalf("scoped caller should succeed: %v", err)
	}
}

func TestBankDetailsRejections(t *testing.T) {
	ctx := context.Background()

	t.Run("validation", func(t *testing.T) {
		svc, store := newBankService(t)
		_, err := svc.Create(ctx, bankAccountID, "06200", "12345678", "Jane")
		var verr *banking.ValidationError
		if !errors.As(err, &verr) || verr.Field != banking.FieldBSB {
			t.Fatalf("expected bsb ValidationError, got %v", err)
		}
		if len(store.rows) != 0 {
			t.Fatal("invalid input must not be stored")
		}
		if a := store.lastAudit(t); a.Outcome != repository.OutcomeRejected {
			t.Fatalf("rejection not audited: %+v", a)
		}
	})

	t.Run("card number", func(t *testing.T) {
		svc, _ := newBankService(t)
		if _, err := svc.Create(ctx, bankAccountID, "062000", "4111111111111111", "Jane"); !errors.Is(err, banking.ErrCardData) {
			t.Fatalf("expected ErrCardData, got %v", err)
		}
	})

	t.Run("budget", func(t *testing.T) {
		svc, store := newBankService(t)
		store.scopes[bankAccountID] = repository.AccountScope{ID: bankAccountID, Type: "VIRTUAL"}
		if _, err := svc.Create(ctx, bankAccountID, "062000", "12345678", "Jane"); !errors.Is(err, ErrNotRealAccount) {
			t.Fatalf("expected ErrNotRealAccount, got %v", err)
		}
	})

	t.Run("archived account", func(t *testing.T) {
		svc, store := newBankService(t)
		scope := store.scopes[bankAccountID]
		scope.Archived = true
		store.scopes[bankAccountID] = scope
		if _, err := svc.Create(ctx, bankAccountID, "062000", "12345678", "Jane"); !errors.Is(err, ErrAccountArchived) {
			t.Fatalf("expected ErrAccountArchived, got %v", err)
		}
	})

	t.Run("duplicate", func(t *testing.T) {
		svc, _ := newBankService(t)
		if _, err := svc.Create(ctx, bankAccountID, "062000", "12345678", "Jane"); err != nil {
			t.Fatal(err)
		}
		if _, err := svc.Create(ctx, bankAccountID, "062000", "12345678", "Jane"); !errors.Is(err, ErrBankDetailsExist) {
			t.Fatalf("expected ErrBankDetailsExist, got %v", err)
		}
	})

	t.Run("unknown account", func(t *testing.T) {
		svc, _ := newBankService(t)
		if _, err := svc.Read(ctx, testUUID(0x77)); !errors.Is(err, ErrAccountNotFound) {
			t.Fatalf("expected ErrAccountNotFound, got %v", err)
		}
	})

	t.Run("no key configured", func(t *testing.T) {
		svc, store := newBankService(t)
		svc.Cipher = nil
		if _, err := svc.Create(ctx, bankAccountID, "062000", "12345678", "Jane"); !errors.Is(err, ErrBankDetailsDisabled) {
			t.Fatalf("expected ErrBankDetailsDisabled, got %v", err)
		}
		if len(store.rows) != 0 {
			t.Fatal("nothing may be stored without a key")
		}
	})
}

func TestBankDetailsReadFailsClosedWhenAuditFails(t *testing.T) {
	svc, store := newBankService(t)
	ctx := context.Background()
	if _, err := svc.Create(ctx, bankAccountID, "062000", "12345678", "Jane"); err != nil {
		t.Fatal(err)
	}
	store.auditErr = errors.New("audit table unavailable")
	if got, err := svc.Read(ctx, bankAccountID); err == nil || got.AccountHolderName != "" {
		t.Fatalf("read must fail closed without an audit trail, got %+v, %v", got, err)
	}
}

func TestBankDetailsPurgeAllowedOnArchivedAccount(t *testing.T) {
	svc, store := newBankService(t)
	ctx := context.Background()
	if _, err := svc.Create(ctx, bankAccountID, "062000", "12345678", "Jane"); err != nil {
		t.Fatal(err)
	}
	scope := store.scopes[bankAccountID]
	scope.Archived = true
	store.scopes[bankAccountID] = scope
	if err := svc.Purge(ctx, bankAccountID); err != nil {
		t.Fatalf("erasure must work on archived accounts: %v", err)
	}
}

func TestBankDetailsStoresBSBWithSeparatorAndReadsLegacy(t *testing.T) {
	svc, store := newBankService(t)
	ctx := scopedCtx(bankSociety)

	if _, err := svc.Create(ctx, bankAccountID, "062000", "12345678", "Jane"); err != nil {
		t.Fatalf("Create: %v", err)
	}
	storedBSB, err := svc.Cipher.OpenString(store.rows[bankAccountID].BSB, columnAAD("bsb", bankAccountID))
	if err != nil {
		t.Fatalf("decrypt stored bsb: %v", err)
	}
	if storedBSB != "062-000" {
		t.Fatalf("stored bsb = %q, want %q", storedBSB, "062-000")
	}

	// Legacy row encrypted before the separator was stored.
	legacyBSB, err := svc.Cipher.SealString("062000", columnAAD("bsb", bankAccountID))
	if err != nil {
		t.Fatalf("seal legacy bsb: %v", err)
	}
	row := store.rows[bankAccountID]
	row.BSB = legacyBSB
	store.rows[bankAccountID] = row

	got, err := svc.Read(ctx, bankAccountID)
	if err != nil {
		t.Fatalf("Read legacy: %v", err)
	}
	if got.BSB != "062-000" {
		t.Fatalf("Read legacy bsb = %q, want %q", got.BSB, "062-000")
	}
}
