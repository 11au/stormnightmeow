package service

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	db "money-module/db/postgres/generated"
	constants "money-module/internal/config"
	"money-module/internal/repository"
	"money-module/internal/requestctx"
	pb "warchest/protos/mm_pb"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	tb "github.com/tigerbeetle/tigerbeetle-go"
)

// --- Fakes ---

type fakeAccountStore struct {
	accounts   map[[16]byte]db.Account
	readErrors map[[16]byte]error
	createErr  error
	archiveErr error

	createdParams []db.CreateAccountParams
	archivedIDs   [][16]byte
}

func newFakeAccountStore() *fakeAccountStore {
	return &fakeAccountStore{
		accounts:   make(map[[16]byte]db.Account),
		readErrors: make(map[[16]byte]error),
	}
}

func (f *fakeAccountStore) CreateAccount(
	_ context.Context,
	arg db.CreateAccountParams,
) error {
	f.createdParams = append(f.createdParams, arg)
	if f.createErr != nil {
		return f.createErr
	}
	f.accounts[arg.ID.Bytes] = db.Account{
		ID:          arg.ID,
		AccountType: arg.AccountType,
		AccountName: arg.AccountName,
		OwnerType:   arg.OwnerType,
		OwnerID:     arg.OwnerID,
		SocietyID:   arg.SocietyID,
	}
	return nil
}

func (f *fakeAccountStore) ReadAccount(
	_ context.Context,
	id pgtype.UUID,
) (db.Account, error) {
	if err, ok := f.readErrors[id.Bytes]; ok {
		return db.Account{}, err
	}
	acc, ok := f.accounts[id.Bytes]
	if !ok {
		return db.Account{}, pgx.ErrNoRows
	}
	return acc, nil
}

func (f *fakeAccountStore) ArchiveAccount(
	_ context.Context,
	id pgtype.UUID,
) error {
	f.archivedIDs = append(f.archivedIDs, id.Bytes)
	if f.archiveErr != nil {
		return f.archiveErr
	}
	if acc, ok := f.accounts[id.Bytes]; ok {
		acc.ArchivedAt = pgtype.Timestamptz{Time: time.Now(), Valid: true}
		f.accounts[id.Bytes] = acc
	}
	return nil
}

type fakeTBClient struct {
	tb.Client // embed interface so only used methods need implementation

	createAccountsRes []tb.CreateAccountResult
	createAccountsErr error
	createdAccounts   []tb.Account

	createTransfersRes []tb.CreateTransferResult
	createTransfersErr error
	createdTransfers   []tb.Transfer

	accountTransfersRes []tb.Transfer
	accountTransfersErr error
	mu                  sync.Mutex // GetAccountTransfers may be called concurrently
	lastAccountFilter   tb.AccountFilter
	accountFilters      []tb.AccountFilter
}

func (f *fakeTBClient) CreateAccounts(
	accounts []tb.Account,
) ([]tb.CreateAccountResult, error) {
	f.createdAccounts = append(f.createdAccounts, accounts...)
	if f.createAccountsErr != nil {
		return nil, f.createAccountsErr
	}
	return f.createAccountsRes, nil
}

func (f *fakeTBClient) CreateTransfers(
	transfers []tb.Transfer,
) ([]tb.CreateTransferResult, error) {
	f.createdTransfers = append(f.createdTransfers, transfers...)
	if f.createTransfersErr != nil {
		return nil, f.createTransfersErr
	}
	return f.createTransfersRes, nil
}

func (f *fakeTBClient) GetAccountTransfers(
	filter tb.AccountFilter,
) ([]tb.Transfer, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastAccountFilter = filter
	f.accountFilters = append(f.accountFilters, filter)
	if f.accountTransfersErr != nil {
		return nil, f.accountTransfersErr
	}
	return f.accountTransfersRes, nil
}

// --- Helpers ---

func testUUID(lastByte byte) [16]byte {
	return [16]byte{
		0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x47, 0x88,
		0x89, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, lastByte,
	}
}

func makeAccount(
	id [16]byte,
	accType db.AccountType,
	archived bool,
) db.Account {
	acc := db.Account{
		ID:          pgtype.UUID{Bytes: id, Valid: true},
		AccountType: db.NullAccountType{AccountType: accType, Valid: true},
		AccountName: "test-account",
		OwnerType:   db.OwnerTypeUSER,
		OwnerID:     pgtype.UUID{Bytes: testUUID(0x99), Valid: true},
	}
	if archived {
		acc.ArchivedAt = pgtype.Timestamptz{Time: time.Now(), Valid: true}
	}
	return acc
}

func tbResults(statuses ...tb.CreateTransferStatus) []tb.CreateTransferResult {
	out := make([]tb.CreateTransferResult, len(statuses))
	for i, s := range statuses {
		out[i] = tb.CreateTransferResult{Status: s}
	}
	return out
}

func seedLiquidityPools(store *fakeAccountStore) {
	realLP := constants.GetRealLedgerLiquidityBookId().Bytes()
	virtualLP := constants.GetVirtualLedgerLiquidityBookId().Bytes()
	store.accounts[realLP] = makeAccount(realLP, db.AccountTypeREAL, false)
	store.accounts[virtualLP] = makeAccount(virtualLP, db.AccountTypeVIRTUAL, false)
}

func assertNoPanicInternalError(
	t *testing.T,
	fn func() ([16]byte, constants.TransactionStatus, error),
) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("unexpected panic: %v", r)
		}
	}()
	txID, status, err := fn()
	if err == nil {
		t.Fatalf("expected error, got nil")
	}
	if txID != ([16]byte{}) {
		t.Fatalf("expected zero txID on error, got %x", txID)
	}
	if status != constants.TransactionInternalError {
		t.Fatalf("expected status %s, got %s", constants.TransactionInternalError, status)
	}
}

// --- Wallet CRUD Tests ---

func fixedID(id [16]byte) func() [16]byte {
	return func() [16]byte { return id }
}

type fakeSocietyReader map[[16]byte]repository.Society

func (f fakeSocietyReader) GetSociety(_ context.Context, id [16]byte) (repository.Society, error) {
	soc, ok := f[id]
	if !ok {
		return repository.Society{}, repository.ErrNotFound
	}
	return soc, nil
}

func TestCreateWallet(t *testing.T) {
	ctx := context.Background()
	id, owner, society := testUUID(1), testUUID(0x99), testUUID(0x50)
	created := []tb.CreateAccountResult{{Status: tb.AccountCreated}}

	t.Run("real account", func(t *testing.T) {
		store := newFakeAccountStore()
		tbClient := &fakeTBClient{createAccountsRes: created}
		svc := MoneyModuleService{Tb: tbClient, Queries: store, NewID: fixedID(id)}

		w, err := svc.CreateWallet(ctx, NewWallet{
			Kind: constants.ACCOUNT, Name: " Main  Wallet ",
			OwnerType: pb.OwnerType_USER, OwnerID: owner,
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if w.ID != id || w.WalletType != pb.WalletType_ACCOUNT || w.Name != "Main Wallet" {
			t.Fatalf("unexpected wallet: %+v", w)
		}
		p := store.createdParams[0]
		if p.ID.Bytes != id || p.OwnerID.Bytes != owner || !p.OwnerID.Valid {
			t.Fatalf("ids not persisted: %+v", p)
		}
		if p.AccountType.AccountType != db.AccountTypeREAL || p.OwnerType != db.OwnerTypeUSER {
			t.Fatalf("wrong types persisted: %+v", p)
		}
		if p.SocietyID.Valid {
			t.Fatalf("society should be NULL")
		}
		acc := tbClient.createdAccounts[0]
		if acc.ID != tb.BytesToUint128(id) || acc.Ledger != constants.RealAccountLedger {
			t.Fatalf("unexpected tigerbeetle account: %+v", acc)
		}
		wantFlags := tb.AccountFlags{DebitsMustNotExceedCredits: true}.ToUint16()
		if acc.Flags != wantFlags {
			t.Errorf("expected flags %d, got %d", wantFlags, acc.Flags)
		}
	})

	t.Run("budget in society", func(t *testing.T) {
		store := newFakeAccountStore()
		tbClient := &fakeTBClient{createAccountsRes: created}
		svc := MoneyModuleService{
			Tb: tbClient, Queries: store, NewID: fixedID(id),
			Societies: fakeSocietyReader{society: {ID: society, Name: "DevSoc"}},
		}
		w, err := svc.CreateWallet(ctx, NewWallet{
			Kind: constants.BUDGET, Name: "Events", OwnerType: pb.OwnerType_ORG,
			OwnerID: owner, SocietyID: society, HasSociety: true,
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if w.WalletType != pb.WalletType_BUDGET || !w.HasSociety || w.SocietyID != society {
			t.Fatalf("unexpected wallet: %+v", w)
		}
		p := store.createdParams[0]
		if p.AccountType.AccountType != db.AccountTypeVIRTUAL ||
			p.OwnerType != db.OwnerTypeORGANISATION ||
			p.SocietyID.Bytes != society || !p.SocietyID.Valid {
			t.Fatalf("unexpected params: %+v", p)
		}
		if tbClient.createdAccounts[0].Ledger != constants.VirtualAccountLedger {
			t.Fatalf("budget must live on the virtual ledger")
		}
	})

	t.Run("rejections", func(t *testing.T) {
		archived := testUUID(0x51)
		svcFor := func() (MoneyModuleService, *fakeAccountStore) {
			store := newFakeAccountStore()
			return MoneyModuleService{
				Tb: &fakeTBClient{createAccountsRes: created}, Queries: store, NewID: fixedID(id),
				Societies: fakeSocietyReader{
					society:  {ID: society},
					archived: {ID: archived, Archived: true},
				},
			}, store
		}
		base := NewWallet{Kind: constants.ACCOUNT, Name: "x", OwnerType: pb.OwnerType_USER, OwnerID: owner}
		cases := map[string]struct {
			ctx  context.Context
			edit func(*NewWallet)
			want error
		}{
			"blank name":       {ctx, func(w *NewWallet) { w.Name = "  " }, ErrInvalidWalletName},
			"zero owner":       {ctx, func(w *NewWallet) { w.OwnerID = [16]byte{} }, ErrInvalidOwner},
			"bad owner type":   {ctx, func(w *NewWallet) { w.OwnerType = pb.OwnerType(9) }, ErrInvalidOwnerType},
			"unknown society":  {ctx, func(w *NewWallet) { w.SocietyID, w.HasSociety = testUUID(0x52), true }, ErrSocietyNotFound},
			"archived society": {ctx, func(w *NewWallet) { w.SocietyID, w.HasSociety = archived, true }, ErrSocietyArchived},
			"scoped caller, other society": {
				requestctx.WithCaller(ctx, requestctx.Caller{Actor: "a", SocietyID: archived, Scoped: true}),
				func(w *NewWallet) { w.SocietyID, w.HasSociety = society, true },
				ErrSocietyMismatch,
			},
			"scoped caller, no society": {
				requestctx.WithCaller(ctx, requestctx.Caller{Actor: "a", SocietyID: society, Scoped: true}),
				func(w *NewWallet) {},
				ErrSocietyMismatch,
			},
		}
		for name, tc := range cases {
			t.Run(name, func(t *testing.T) {
				svc, store := svcFor()
				w := base
				tc.edit(&w)
				if _, err := svc.CreateWallet(tc.ctx, w); !errors.Is(err, tc.want) {
					t.Fatalf("expected %v, got %v", tc.want, err)
				}
				if len(store.createdParams) != 0 {
					t.Fatalf("nothing should be persisted")
				}
			})
		}
	})

	t.Run("tigerbeetle error skips postgres", func(t *testing.T) {
		for name, tbClient := range map[string]*fakeTBClient{
			"transport": {createAccountsErr: errors.New("tb down")},
			"status":    {createAccountsRes: []tb.CreateAccountResult{{Status: tb.AccountExists}}},
		} {
			t.Run(name, func(t *testing.T) {
				store := newFakeAccountStore()
				svc := MoneyModuleService{Tb: tbClient, Queries: store}
				if _, err := svc.CreateWallet(ctx, NewWallet{Name: "Main", OwnerID: owner}); err == nil {
					t.Fatalf("expected error, got nil")
				}
				if len(store.createdParams) != 0 {
					t.Fatalf("expected postgres not to be called on tigerbeetle error")
				}
			})
		}
	})

	t.Run("postgres error propagated", func(t *testing.T) {
		store := newFakeAccountStore()
		store.createErr = errors.New("db down")
		tbClient := &fakeTBClient{createAccountsRes: created}
		svc := MoneyModuleService{Tb: tbClient, Queries: store}

		if _, err := svc.CreateWallet(ctx, NewWallet{Name: "Main", OwnerID: owner}); err == nil {
			t.Fatalf("expected error, got nil")
		}
	})
}

func TestReadWallet(t *testing.T) {
	ctx := context.Background()
	id := testUUID(1)
	society := testUUID(0x50)

	t.Run("success active user account", func(t *testing.T) {
		store := newFakeAccountStore()
		store.accounts[id] = makeAccount(id, db.AccountTypeREAL, false)
		svc := MoneyModuleService{Queries: store}

		w, err := svc.ReadWallet(ctx, id)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if w.OwnerType != pb.OwnerType_USER || w.Name != "test-account" ||
			w.Archived || w.WalletType != pb.WalletType_ACCOUNT || w.ID != id {
			t.Fatalf("unexpected wallet: %+v", w)
		}
		if w.OwnerID != testUUID(0x99) {
			t.Errorf("unexpected owner id")
		}
	})

	t.Run("archived org budget", func(t *testing.T) {
		store := newFakeAccountStore()
		acc := makeAccount(id, db.AccountTypeVIRTUAL, true)
		acc.OwnerType = db.OwnerTypeORGANISATION
		store.accounts[id] = acc
		svc := MoneyModuleService{Queries: store}

		w, err := svc.ReadWallet(ctx, id)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if w.OwnerType != pb.OwnerType_ORG || !w.Archived || w.WalletType != pb.WalletType_BUDGET {
			t.Fatalf("unexpected wallet: %+v", w)
		}
	})

	t.Run("not found", func(t *testing.T) {
		svc := MoneyModuleService{Queries: newFakeAccountStore()}
		if _, err := svc.ReadWallet(ctx, id); !errors.Is(err, ErrAccountNotFound) {
			t.Fatalf("expected ErrAccountNotFound, got %v", err)
		}
	})

	t.Run("society isolation", func(t *testing.T) {
		store := newFakeAccountStore()
		acc := makeAccount(id, db.AccountTypeREAL, false)
		acc.SocietyID = pgtype.UUID{Bytes: society, Valid: true}
		store.accounts[id] = acc
		svc := MoneyModuleService{Queries: store}

		own := requestctx.WithCaller(ctx, requestctx.Caller{Actor: "a", SocietyID: society, Scoped: true})
		if w, err := svc.ReadWallet(own, id); err != nil || w.SocietyID != society || !w.HasSociety {
			t.Fatalf("own society: %+v, %v", w, err)
		}
		other := requestctx.WithCaller(ctx, requestctx.Caller{Actor: "a", SocietyID: testUUID(0x51), Scoped: true})
		if _, err := svc.ReadWallet(other, id); !errors.Is(err, ErrAccountNotFound) {
			t.Fatalf("other society must look like not found, got %v", err)
		}
	})

	t.Run("system account reported as not found, never panics", func(t *testing.T) {
		// A PLATFORM/WORLD system account is reachable by its seeded id.
		// Reading it must not crash the server (no panic); it is reported
		// as not found like any non-user wallet.
		for _, ot := range []db.OwnerType{db.OwnerTypePLATFORM, db.OwnerTypeWORLD} {
			store := newFakeAccountStore()
			acc := makeAccount(id, db.AccountTypeREAL, false)
			acc.OwnerType = ot
			store.accounts[id] = acc
			svc := MoneyModuleService{Queries: store}

			if _, err := svc.ReadWallet(ctx, id); !errors.Is(err, ErrAccountNotFound) {
				t.Fatalf("owner_type %s: expected ErrAccountNotFound, got %v", ot, err)
			}
		}
	})
}

func TestArchiveWallet(t *testing.T) {
	ctx := context.Background()
	id := testUUID(1)

	t.Run("success", func(t *testing.T) {
		store := newFakeAccountStore()
		store.accounts[id] = makeAccount(id, db.AccountTypeREAL, false)
		svc := MoneyModuleService{Queries: store}

		w, err := svc.ArchiveWallet(ctx, id)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !w.Archived || !store.accounts[id].ArchivedAt.Valid {
			t.Errorf("expected account to be marked archived")
		}
	})

	t.Run("error propagated", func(t *testing.T) {
		store := newFakeAccountStore()
		store.accounts[id] = makeAccount(id, db.AccountTypeREAL, false)
		store.archiveErr = errors.New("archive failed")
		svc := MoneyModuleService{Queries: store}

		if _, err := svc.ArchiveWallet(ctx, id); err == nil {
			t.Fatalf("expected error, got nil")
		}
	})

	t.Run("missing wallet is not archived", func(t *testing.T) {
		store := newFakeAccountStore()
		svc := MoneyModuleService{Queries: store}
		if _, err := svc.ArchiveWallet(ctx, id); !errors.Is(err, ErrAccountNotFound) {
			t.Fatalf("expected ErrAccountNotFound, got %v", err)
		}
		if len(store.archivedIDs) != 0 {
			t.Fatalf("archive must not run for a missing wallet")
		}
	})
}

// --- AccountToAccount Tests ---

func TestAccountToAccount_Success(t *testing.T) {
	ctx := context.Background()
	payer, payee := testUUID(1), testUUID(2)

	store := newFakeAccountStore()
	store.accounts[payer] = makeAccount(payer, db.AccountTypeREAL, false)
	store.accounts[payee] = makeAccount(payee, db.AccountTypeREAL, false)

	tbClient := &fakeTBClient{
		createTransfersRes: tbResults(tb.TransferCreated),
	}
	svc := MoneyModuleService{Tb: tbClient, Queries: store}

	txID, status, err := svc.AccountToAccount(ctx, payer, payee, 500)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if status != constants.TransactionSuccess {
		t.Fatalf("expected %s, got %s", constants.TransactionSuccess, status)
	}
	if len(tbClient.createdTransfers) != 1 {
		t.Fatalf("expected 1 transfer, got %d", len(tbClient.createdTransfers))
	}
	tr := tbClient.createdTransfers[0]
	if txID == ([16]byte{}) || txID != tr.ID.Bytes() || txID != tr.UserData128.Bytes() {
		t.Errorf("expected txID to match transfer ID and UserData128")
	}
	if tr.DebitAccountID != tb.BytesToUint128(payer) ||
		tr.CreditAccountID != tb.BytesToUint128(payee) {
		t.Errorf("unexpected debit/credit account IDs")
	}
	if tr.Amount != tb.ToUint128(500) {
		t.Errorf("expected amount 500, got %v", tr.Amount)
	}
	if tr.Ledger != constants.RealAccountLedger ||
		tr.Code != constants.RealAccountCode {
		t.Errorf("expected RealAccountLedger/Code, got %d/%d", tr.Ledger, tr.Code)
	}
	if tr.Flags != 0 {
		t.Errorf("expected Flags=0, got %d", tr.Flags)
	}
}

type accountToAccountErrorCase struct {
	name       string
	payer      [16]byte
	payee      [16]byte
	amount     uint64
	setup      func(store *fakeAccountStore, tbClient *fakeTBClient)
	wantStatus constants.TransactionStatus
}

func runAccountToAccountErrorCases(t *testing.T, tests []accountToAccountErrorCase) {
	t.Helper()
	ctx := context.Background()
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			store := newFakeAccountStore()
			tbClient := &fakeTBClient{}
			tc.setup(store, tbClient)
			svc := MoneyModuleService{Tb: tbClient, Queries: store}

			txID, status, err :=
				svc.AccountToAccount(ctx, tc.payer, tc.payee, tc.amount)
			if err == nil {
				t.Fatalf("expected error, got nil")
			}
			if txID != ([16]byte{}) {
				t.Fatalf("expected zero txID on error, got %x", txID)
			}
			if status != tc.wantStatus {
				t.Fatalf("expected status %s, got %s", tc.wantStatus, status)
			}
		})
	}
}

func TestAccountToAccount_ValidationErrors(t *testing.T) {
	payer, payee := testUUID(1), testUUID(2)
	runAccountToAccountErrorCases(t, []accountToAccountErrorCase{
		{
			name:       "zero amount",
			payer:      payer,
			payee:      payee,
			amount:     0,
			setup:      func(_ *fakeAccountStore, _ *fakeTBClient) {},
			wantStatus: constants.TransactionInvalidAmount,
		},
		{
			name:       "same account",
			payer:      payer,
			payee:      payer,
			amount:     100,
			setup:      func(_ *fakeAccountStore, _ *fakeTBClient) {},
			wantStatus: constants.TransactionSameAccount,
		},
		{
			name:   "payer not found",
			payer:  payer,
			payee:  payee,
			amount: 100,
			setup: func(store *fakeAccountStore, _ *fakeTBClient) {
				store.accounts[payee] = makeAccount(payee, db.AccountTypeREAL, false)
			},
			wantStatus: constants.TransactionPayerNotFound,
		},
		{
			name:   "payer db error",
			payer:  payer,
			payee:  payee,
			amount: 100,
			setup: func(store *fakeAccountStore, _ *fakeTBClient) {
				store.readErrors[payer] = errors.New("connection reset")
			},
			wantStatus: constants.TransactionInternalError,
		},
		{
			name:   "payer archived",
			payer:  payer,
			payee:  payee,
			amount: 100,
			setup: func(store *fakeAccountStore, _ *fakeTBClient) {
				store.accounts[payer] = makeAccount(payer, db.AccountTypeREAL, true)
				store.accounts[payee] = makeAccount(payee, db.AccountTypeREAL, false)
			},
			wantStatus: constants.TransactionPayerArchived,
		},
		{
			name:   "payer is virtual budget",
			payer:  payer,
			payee:  payee,
			amount: 100,
			setup: func(store *fakeAccountStore, _ *fakeTBClient) {
				store.accounts[payer] = makeAccount(payer, db.AccountTypeVIRTUAL, false)
				store.accounts[payee] = makeAccount(payee, db.AccountTypeREAL, false)
			},
			wantStatus: constants.TransactionInvalidAccountType,
		},
	})
}

func TestAccountToAccount_PayeeErrors(t *testing.T) {
	payer, payee := testUUID(1), testUUID(2)
	runAccountToAccountErrorCases(t, []accountToAccountErrorCase{
		{
			name:   "payee not found",
			payer:  payer,
			payee:  payee,
			amount: 100,
			setup: func(store *fakeAccountStore, _ *fakeTBClient) {
				store.accounts[payer] = makeAccount(payer, db.AccountTypeREAL, false)
			},
			wantStatus: constants.TransactionPayeeNotFound,
		},
		{
			name:   "payee db error",
			payer:  payer,
			payee:  payee,
			amount: 100,
			setup: func(store *fakeAccountStore, _ *fakeTBClient) {
				store.accounts[payer] = makeAccount(payer, db.AccountTypeREAL, false)
				store.readErrors[payee] = errors.New("connection reset")
			},
			wantStatus: constants.TransactionInternalError,
		},
		{
			name:   "payee archived",
			payer:  payer,
			payee:  payee,
			amount: 100,
			setup: func(store *fakeAccountStore, _ *fakeTBClient) {
				store.accounts[payer] = makeAccount(payer, db.AccountTypeREAL, false)
				store.accounts[payee] = makeAccount(payee, db.AccountTypeREAL, true)
			},
			wantStatus: constants.TransactionPayeeArchived,
		},
		{
			name:   "payee is virtual budget",
			payer:  payer,
			payee:  payee,
			amount: 100,
			setup: func(store *fakeAccountStore, _ *fakeTBClient) {
				store.accounts[payer] = makeAccount(payer, db.AccountTypeREAL, false)
				store.accounts[payee] = makeAccount(payee, db.AccountTypeVIRTUAL, false)
			},
			wantStatus: constants.TransactionInvalidAccountType,
		},
	})
}

func TestAccountToAccount_TigerBeetleErrors(t *testing.T) {
	payer, payee := testUUID(1), testUUID(2)
	seedBoth := func(store *fakeAccountStore) {
		store.accounts[payer] = makeAccount(payer, db.AccountTypeREAL, false)
		store.accounts[payee] = makeAccount(payee, db.AccountTypeREAL, false)
	}
	runAccountToAccountErrorCases(t, []accountToAccountErrorCase{
		{
			name:   "tigerbeetle transport error",
			payer:  payer,
			payee:  payee,
			amount: 100,
			setup: func(store *fakeAccountStore, tbClient *fakeTBClient) {
				seedBoth(store)
				tbClient.createTransfersErr = errors.New("tb timeout")
			},
			wantStatus: constants.TransactionInternalError,
		},
		{
			name:   "insufficient funds exceeds credits",
			payer:  payer,
			payee:  payee,
			amount: 100,
			setup: func(store *fakeAccountStore, tbClient *fakeTBClient) {
				seedBoth(store)
				tbClient.createTransfersRes = tbResults(tb.TransferExceedsCredits)
			},
			wantStatus: constants.TransactionInsufficientFunds,
		},
		{
			name:   "insufficient funds exceeds debits",
			payer:  payer,
			payee:  payee,
			amount: 100,
			setup: func(store *fakeAccountStore, tbClient *fakeTBClient) {
				seedBoth(store)
				tbClient.createTransfersRes = tbResults(tb.TransferExceedsDebits)
			},
			wantStatus: constants.TransactionInsufficientFunds,
		},
		{
			name:   "unmapped tigerbeetle failure",
			payer:  payer,
			payee:  payee,
			amount: 100,
			setup: func(store *fakeAccountStore, tbClient *fakeTBClient) {
				seedBoth(store)
				tbClient.createTransfersRes = tbResults(tb.TransferOverflowsDebits)
			},
			wantStatus: constants.TransactionTransferFailed,
		},
	})
}

func TestAccountToAccount_Panics(t *testing.T) {
	ctx := context.Background()
	payer, payee := testUUID(1), testUUID(2)
	seedBoth := func(store *fakeAccountStore) {
		store.accounts[payer] = makeAccount(payer, db.AccountTypeREAL, false)
		store.accounts[payee] = makeAccount(payee, db.AccountTypeREAL, false)
	}

	tests := []struct {
		name  string
		setup func(store *fakeAccountStore, tbClient *fakeTBClient)
	}{
		{
			name: "payer NULL account_type",
			setup: func(store *fakeAccountStore, _ *fakeTBClient) {
				acc := makeAccount(payer, db.AccountTypeREAL, false)
				acc.AccountType.Valid = false
				store.accounts[payer] = acc
				store.accounts[payee] = makeAccount(payee, db.AccountTypeREAL, false)
			},
		},
		{
			name: "payee NULL account_type",
			setup: func(store *fakeAccountStore, _ *fakeTBClient) {
				store.accounts[payer] = makeAccount(payer, db.AccountTypeREAL, false)
				acc := makeAccount(payee, db.AccountTypeREAL, false)
				acc.AccountType.Valid = false
				store.accounts[payee] = acc
			},
		},
		{
			name: "unexpected result count",
			setup: func(store *fakeAccountStore, tbClient *fakeTBClient) {
				seedBoth(store)
				tbClient.createTransfersRes = tbResults()
			},
		},
		{
			name: "desync debit account not found",
			setup: func(store *fakeAccountStore, tbClient *fakeTBClient) {
				seedBoth(store)
				tbClient.createTransfersRes = tbResults(tb.TransferDebitAccountNotFound)
			},
		},
		{
			name: "desync credit account closed",
			setup: func(store *fakeAccountStore, tbClient *fakeTBClient) {
				seedBoth(store)
				tbClient.createTransfersRes = tbResults(
					tb.TransferCreditAccountAlreadyClosed,
				)
			},
		},
		{
			name: "desync ledger mismatch",
			setup: func(store *fakeAccountStore, tbClient *fakeTBClient) {
				seedBoth(store)
				tbClient.createTransfersRes = tbResults(
					tb.TransferAccountsMustHaveTheSameLedger,
				)
			},
		},
		{
			name: "invariant duplicate transfer ID",
			setup: func(store *fakeAccountStore, tbClient *fakeTBClient) {
				seedBoth(store)
				tbClient.createTransfersRes = tbResults(tb.TransferExists)
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			store := newFakeAccountStore()
			tbClient := &fakeTBClient{}
			tc.setup(store, tbClient)
			svc := MoneyModuleService{Tb: tbClient, Queries: store}

			assertNoPanicInternalError(t, func() ([16]byte, constants.TransactionStatus, error) {
				return svc.AccountToAccount(ctx, payer, payee, 100)
			})
		})
	}
}

// --- BudgetToBudget Tests ---

func TestBudgetToBudget(t *testing.T) {
	ctx := context.Background()
	payer, payee := testUUID(10), testUUID(11)

	t.Run("success", func(t *testing.T) {
		store := newFakeAccountStore()
		store.accounts[payer] = makeAccount(payer, db.AccountTypeVIRTUAL, false)
		store.accounts[payee] = makeAccount(payee, db.AccountTypeVIRTUAL, false)

		tbClient := &fakeTBClient{
			createTransfersRes: tbResults(tb.TransferCreated),
		}
		svc := MoneyModuleService{Tb: tbClient, Queries: store}

		txID, status, err := svc.BudgetToBudget(ctx, payer, payee, 250)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if status != constants.TransactionSuccess {
			t.Fatalf("expected %s, got %s", constants.TransactionSuccess, status)
		}
		tr := tbClient.createdTransfers[0]
		if txID == ([16]byte{}) || txID != tr.ID.Bytes() {
			t.Errorf("expected txID to match transfer ID")
		}
		if tr.Ledger != constants.VirtualAccountLedger ||
			tr.Code != constants.VirtualAccountCode {
			t.Errorf("expected virtual ledger/code, got %d/%d", tr.Ledger, tr.Code)
		}
	})

	t.Run("rejects real account as payer", func(t *testing.T) {
		store := newFakeAccountStore()
		store.accounts[payer] = makeAccount(payer, db.AccountTypeREAL, false)
		store.accounts[payee] = makeAccount(payee, db.AccountTypeVIRTUAL, false)
		svc := MoneyModuleService{Tb: &fakeTBClient{}, Queries: store}

		_, status, err := svc.BudgetToBudget(ctx, payer, payee, 250)
		if err == nil || status != constants.TransactionInvalidAccountType {
			t.Fatalf("expected invalid account type, got (%s, %v)", status, err)
		}
	})

	t.Run("rejects real account as payee", func(t *testing.T) {
		store := newFakeAccountStore()
		store.accounts[payer] = makeAccount(payer, db.AccountTypeVIRTUAL, false)
		store.accounts[payee] = makeAccount(payee, db.AccountTypeREAL, false)
		svc := MoneyModuleService{Tb: &fakeTBClient{}, Queries: store}

		_, status, err := svc.BudgetToBudget(ctx, payer, payee, 250)
		if err == nil || status != constants.TransactionInvalidAccountType {
			t.Fatalf("expected invalid account type, got (%s, %v)", status, err)
		}
	})
}

// --- AccountToBudget Tests ---

func TestAccountToBudget_Success(t *testing.T) {
	ctx := context.Background()
	accID, budgetID := testUUID(20), testUUID(21)

	store := newFakeAccountStore()
	seedLiquidityPools(store)
	store.accounts[accID] = makeAccount(accID, db.AccountTypeREAL, false)
	store.accounts[budgetID] = makeAccount(budgetID, db.AccountTypeVIRTUAL, false)

	tbClient := &fakeTBClient{
		createTransfersRes: tbResults(tb.TransferCreated, tb.TransferCreated),
	}
	svc := MoneyModuleService{Tb: tbClient, Queries: store}

	txID, status, err := svc.AccountToBudget(ctx, accID, budgetID, 1000)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if status != constants.TransactionSuccess {
		t.Fatalf("expected %s, got %s", constants.TransactionSuccess, status)
	}
	if len(tbClient.createdTransfers) != 2 {
		t.Fatalf("expected 2 linked transfers, got %d", len(tbClient.createdTransfers))
	}

	leg1, leg2 := tbClient.createdTransfers[0], tbClient.createdTransfers[1]
	if txID == ([16]byte{}) ||
		leg1.UserData128.Bytes() != txID ||
		leg2.UserData128.Bytes() != txID {
		t.Errorf("expected both linked legs to share txID in UserData128")
	}
	if leg1.DebitAccountID != tb.BytesToUint128(accID) ||
		leg1.CreditAccountID != constants.GetRealLedgerLiquidityBookId() {
		t.Errorf("leg 1 debit/credit mismatch")
	}
	expectedLinkedFlag := tb.TransferFlags{Linked: true}.ToUint16()
	if leg1.Ledger != constants.RealAccountLedger || leg1.Flags != expectedLinkedFlag {
		t.Errorf("leg 1 mismatch: ledger=%d flags=%d", leg1.Ledger, leg1.Flags)
	}
	if leg2.DebitAccountID != constants.GetVirtualLedgerLiquidityBookId() ||
		leg2.CreditAccountID != tb.BytesToUint128(budgetID) {
		t.Errorf("leg 2 debit/credit mismatch")
	}
	if leg2.Ledger != constants.VirtualAccountLedger || leg2.Flags != 0 {
		t.Errorf("leg 2 mismatch: ledger=%d flags=%d", leg2.Ledger, leg2.Flags)
	}
}

type accountToBudgetErrorCase struct {
	name       string
	accID      [16]byte
	budgetID   [16]byte
	amount     uint64
	setup      func(store *fakeAccountStore, tbClient *fakeTBClient)
	wantStatus constants.TransactionStatus
}

func runAccountToBudgetErrorCases(t *testing.T, tests []accountToBudgetErrorCase) {
	t.Helper()
	ctx := context.Background()
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			store := newFakeAccountStore()
			tbClient := &fakeTBClient{}
			tc.setup(store, tbClient)
			svc := MoneyModuleService{Tb: tbClient, Queries: store}

			txID, status, err :=
				svc.AccountToBudget(ctx, tc.accID, tc.budgetID, tc.amount)
			if err == nil {
				t.Fatalf("expected error, got nil")
			}
			if txID != ([16]byte{}) {
				t.Fatalf("expected zero txID on error, got %x", txID)
			}
			if status != tc.wantStatus {
				t.Fatalf("expected status %s, got %s", tc.wantStatus, status)
			}
		})
	}
}

func TestAccountToBudget_ValidationErrors(t *testing.T) {
	accID, budgetID := testUUID(20), testUUID(21)
	runAccountToBudgetErrorCases(t, []accountToBudgetErrorCase{
		{
			name:       "zero amount",
			accID:      accID,
			budgetID:   budgetID,
			amount:     0,
			setup:      func(_ *fakeAccountStore, _ *fakeTBClient) {},
			wantStatus: constants.TransactionInvalidAmount,
		},
		{
			name:       "same UUID",
			accID:      accID,
			budgetID:   accID,
			amount:     100,
			setup:      func(_ *fakeAccountStore, _ *fakeTBClient) {},
			wantStatus: constants.TransactionSameAccount,
		},
		{
			name:     "account is virtual instead of real",
			accID:    accID,
			budgetID: budgetID,
			amount:   100,
			setup: func(store *fakeAccountStore, _ *fakeTBClient) {
				seedLiquidityPools(store)
				store.accounts[accID] = makeAccount(accID, db.AccountTypeVIRTUAL, false)
				store.accounts[budgetID] =
					makeAccount(budgetID, db.AccountTypeVIRTUAL, false)
			},
			wantStatus: constants.TransactionInvalidAccountType,
		},
		{
			name:     "budget not found",
			accID:    accID,
			budgetID: budgetID,
			amount:   100,
			setup: func(store *fakeAccountStore, _ *fakeTBClient) {
				seedLiquidityPools(store)
				store.accounts[accID] = makeAccount(accID, db.AccountTypeREAL, false)
			},
			wantStatus: constants.TransactionPayeeNotFound,
		},
		{
			name:     "budget archived",
			accID:    accID,
			budgetID: budgetID,
			amount:   100,
			setup: func(store *fakeAccountStore, _ *fakeTBClient) {
				seedLiquidityPools(store)
				store.accounts[accID] = makeAccount(accID, db.AccountTypeREAL, false)
				store.accounts[budgetID] =
					makeAccount(budgetID, db.AccountTypeVIRTUAL, true)
			},
			wantStatus: constants.TransactionPayeeArchived,
		},
		{
			name:     "budget is real instead of virtual",
			accID:    accID,
			budgetID: budgetID,
			amount:   100,
			setup: func(store *fakeAccountStore, _ *fakeTBClient) {
				seedLiquidityPools(store)
				store.accounts[accID] = makeAccount(accID, db.AccountTypeREAL, false)
				store.accounts[budgetID] =
					makeAccount(budgetID, db.AccountTypeREAL, false)
			},
			wantStatus: constants.TransactionInvalidAccountType,
		},
	})
}

func TestAccountToBudget_TigerBeetleErrors(t *testing.T) {
	accID, budgetID := testUUID(20), testUUID(21)
	seedValid := func(store *fakeAccountStore) {
		seedLiquidityPools(store)
		store.accounts[accID] = makeAccount(accID, db.AccountTypeREAL, false)
		store.accounts[budgetID] = makeAccount(budgetID, db.AccountTypeVIRTUAL, false)
	}
	runAccountToBudgetErrorCases(t, []accountToBudgetErrorCase{
		{
			name:     "leg 0 insufficient funds fails linked chain",
			accID:    accID,
			budgetID: budgetID,
			amount:   100,
			setup: func(store *fakeAccountStore, tbClient *fakeTBClient) {
				seedValid(store)
				tbClient.createTransfersRes = tbResults(
					tb.TransferExceedsCredits,
					tb.TransferLinkedEventFailed,
				)
			},
			wantStatus: constants.TransactionInsufficientFunds,
		},
		{
			name:     "leg 1 insufficient funds fails linked chain",
			accID:    accID,
			budgetID: budgetID,
			amount:   100,
			setup: func(store *fakeAccountStore, tbClient *fakeTBClient) {
				seedValid(store)
				tbClient.createTransfersRes = tbResults(
					tb.TransferLinkedEventFailed,
					tb.TransferExceedsDebits,
				)
			},
			wantStatus: constants.TransactionInsufficientFunds,
		},
		{
			name:     "tigerbeetle transport error",
			accID:    accID,
			budgetID: budgetID,
			amount:   100,
			setup: func(store *fakeAccountStore, tbClient *fakeTBClient) {
				seedValid(store)
				tbClient.createTransfersErr = errors.New("network error")
			},
			wantStatus: constants.TransactionInternalError,
		},
	})
}

func TestAccountToBudget_Panics(t *testing.T) {
	ctx := context.Background()
	accID, budgetID := testUUID(20), testUUID(21)
	seedValid := func(store *fakeAccountStore) {
		seedLiquidityPools(store)
		store.accounts[accID] = makeAccount(accID, db.AccountTypeREAL, false)
		store.accounts[budgetID] = makeAccount(budgetID, db.AccountTypeVIRTUAL, false)
	}

	tests := []struct {
		name  string
		setup func(store *fakeAccountStore, tbClient *fakeTBClient)
	}{
		{
			name: "missing real liquidity pool in postgres",
			setup: func(store *fakeAccountStore, _ *fakeTBClient) {
				store.accounts[accID] = makeAccount(accID, db.AccountTypeREAL, false)
				store.accounts[budgetID] =
					makeAccount(budgetID, db.AccountTypeVIRTUAL, false)
			},
		},
		{
			name: "missing virtual liquidity pool in postgres",
			setup: func(store *fakeAccountStore, _ *fakeTBClient) {
				realLP := constants.GetRealLedgerLiquidityBookId().Bytes()
				store.accounts[realLP] = makeAccount(realLP, db.AccountTypeREAL, false)
				store.accounts[accID] = makeAccount(accID, db.AccountTypeREAL, false)
				store.accounts[budgetID] =
					makeAccount(budgetID, db.AccountTypeVIRTUAL, false)
			},
		},
		{
			name: "wrong result count",
			setup: func(store *fakeAccountStore, tbClient *fakeTBClient) {
				seedValid(store)
				tbClient.createTransfersRes = tbResults(tb.TransferCreated)
			},
		},
		{
			name: "linked failure with no root cause",
			setup: func(store *fakeAccountStore, tbClient *fakeTBClient) {
				seedValid(store)
				tbClient.createTransfersRes = tbResults(
					tb.TransferLinkedEventFailed,
					tb.TransferLinkedEventFailed,
				)
			},
		},
		{
			name: "desync on leg 2",
			setup: func(store *fakeAccountStore, tbClient *fakeTBClient) {
				seedValid(store)
				tbClient.createTransfersRes = tbResults(
					tb.TransferLinkedEventFailed,
					tb.TransferCreditAccountNotFound,
				)
			},
		},
		{
			name: "linked event chain open",
			setup: func(store *fakeAccountStore, tbClient *fakeTBClient) {
				seedValid(store)
				tbClient.createTransfersRes = tbResults(
					tb.TransferLinkedEventFailed,
					tb.TransferLinkedEventChainOpen,
				)
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			store := newFakeAccountStore()
			tbClient := &fakeTBClient{}
			tc.setup(store, tbClient)
			svc := MoneyModuleService{Tb: tbClient, Queries: store}

			assertNoPanicInternalError(t, func() ([16]byte, constants.TransactionStatus, error) {
				return svc.AccountToBudget(ctx, accID, budgetID, 100)
			})
		})
	}
}

// --- GetAllAccountTransfers / GetAllBudgetTransfers Tests ---

func TestGetAllTransfers(t *testing.T) {
	ctx := context.Background()
	accID, budgetID := testUUID(30), testUUID(31)

	t.Run("account transfers success", func(t *testing.T) {
		store := newFakeAccountStore()
		store.accounts[accID] = makeAccount(accID, db.AccountTypeREAL, false)
		wantTransfers := []tb.Transfer{{ID: tb.ID(), Amount: tb.ToUint128(50)}}
		tbClient := &fakeTBClient{accountTransfersRes: wantTransfers}
		svc := MoneyModuleService{Tb: tbClient, Queries: store}

		got, status, err := svc.GetAllAccountTransfers(ctx, accID)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if status != constants.TransactionSuccess {
			t.Fatalf("expected %s, got %s", constants.TransactionSuccess, status)
		}
		if len(got) != 1 || got[0].ID != wantTransfers[0].ID {
			t.Errorf("unexpected transfers returned: %+v", got)
		}
		if tbClient.lastAccountFilter.AccountID != tb.BytesToUint128(accID) {
			t.Errorf("unexpected AccountFilter.AccountID")
		}
		flags := tbClient.lastAccountFilter.AccountFilterFlags()
		limit := tbClient.lastAccountFilter.Limit
		if !flags.Debits || !flags.Credits || limit == 0 {
			t.Errorf("unexpected filter flags=%+v limit=%d", flags, limit)
		}
	})

	t.Run("budget transfers success", func(t *testing.T) {
		store := newFakeAccountStore()
		store.accounts[budgetID] = makeAccount(budgetID, db.AccountTypeVIRTUAL, false)
		tbClient := &fakeTBClient{accountTransfersRes: []tb.Transfer{{ID: tb.ID()}}}
		svc := MoneyModuleService{Tb: tbClient, Queries: store}

		got, status, err := svc.GetAllBudgetTransfers(ctx, budgetID)
		if err != nil || status != constants.TransactionSuccess || len(got) != 1 {
			t.Fatalf("unexpected: got=%d status=%s err=%v", len(got), status, err)
		}
	})

	t.Run("account not found", func(t *testing.T) {
		svc := MoneyModuleService{Tb: &fakeTBClient{}, Queries: newFakeAccountStore()}
		_, status, err := svc.GetAllAccountTransfers(ctx, accID)
		if err == nil || status != constants.TransactionAccountNotFound {
			t.Fatalf("expected TransactionAccountNotFound, got (%s, %v)", status, err)
		}
	})

	t.Run("account archived", func(t *testing.T) {
		store := newFakeAccountStore()
		store.accounts[accID] = makeAccount(accID, db.AccountTypeREAL, true)
		svc := MoneyModuleService{Tb: &fakeTBClient{}, Queries: store}
		_, status, err := svc.GetAllAccountTransfers(ctx, accID)
		if err == nil || status != constants.TransactionAccountArchived {
			t.Fatalf("expected TransactionAccountArchived, got (%s, %v)", status, err)
		}
	})

	t.Run("wrong account type rejected", func(t *testing.T) {
		store := newFakeAccountStore()
		store.accounts[accID] = makeAccount(accID, db.AccountTypeREAL, false)
		svc := MoneyModuleService{Tb: &fakeTBClient{}, Queries: store}
		_, status, err := svc.GetAllBudgetTransfers(ctx, accID)
		if err == nil || status != constants.TransactionInvalidAccountType {
			t.Fatalf("expected invalid account type, got (%s, %v)", status, err)
		}
	})

	t.Run("tigerbeetle error", func(t *testing.T) {
		store := newFakeAccountStore()
		store.accounts[accID] = makeAccount(accID, db.AccountTypeREAL, false)
		tbClient := &fakeTBClient{accountTransfersErr: errors.New("tb down")}
		svc := MoneyModuleService{Tb: tbClient, Queries: store}
		_, status, err := svc.GetAllAccountTransfers(ctx, accID)
		if err == nil || status != constants.TransactionInternalError {
			t.Fatalf("expected TransactionInternalError, got (%s, %v)", status, err)
		}
	})
}
