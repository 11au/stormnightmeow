package service

import (
	"context"
	"errors"
	"fmt"
	db "money-module/db/postgres/generated"

	pb "warchest/protos/mm_pb"

	constants "money-module/internal/config"
	"money-module/internal/repository"
	"money-module/internal/requestctx"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	tb "github.com/tigerbeetle/tigerbeetle-go"
)

// accountTransfersLimit caps one account/budget transfer-history response.
// 8189 is TigerBeetle's maximum reply size for this query.
const accountTransfersLimit = 8189

// AccountStore is the subset of the sqlc queries the service uses, so tests
// can substitute a fake.
type AccountStore interface {
	CreateAccount(ctx context.Context, arg db.CreateAccountParams) error
	ReadAccount(ctx context.Context, id pgtype.UUID) (db.Account, error)
	ArchiveAccount(ctx context.Context, id pgtype.UUID) error
}

// SocietyReader looks up societies when wallets are attached to one.
type SocietyReader interface {
	GetSociety(ctx context.Context, id [16]byte) (repository.Society, error)
}

type MoneyModuleService struct {
	Tb        tb.Client
	Pg        *pgxpool.Pool
	Queries   AccountStore
	Societies SocietyReader
	// NewID is overridable in tests.
	NewID func() [16]byte
}

func (MMS MoneyModuleService) queries() AccountStore {
	if MMS.Queries != nil {
		return MMS.Queries
	}
	return db.New(MMS.Pg)
}

func (MMS MoneyModuleService) newID() [16]byte {
	if MMS.NewID != nil {
		return MMS.NewID()
	}
	return tb.ID().Bytes()
}

// Public methods for various types of transactions.
type TransactionService interface {
	AccountToBudget(
		ctx context.Context,
		accountUuid [16]byte,
		budgetUuid [16]byte,
		amount uint64,
	) ([16]byte, constants.TransactionStatus, error)
	BudgetToAccount(
		ctx context.Context,
		accountUuid [16]byte,
		budgetUuid [16]byte,
		amount uint64,
	) ([16]byte, constants.TransactionStatus, error)
	AccountToAccount(
		ctx context.Context,
		payer [16]byte,
		payee [16]byte,
		amount uint64,
	) ([16]byte, constants.TransactionStatus, error)
	BudgetToBudget(
		ctx context.Context,
		payer [16]byte,
		payee [16]byte,
		amount uint64,
	) ([16]byte, constants.TransactionStatus, error)
	RootAccountToAccount(
		ctx context.Context,
		accountUuid [16]byte,
		amount uint64,
	) ([16]byte, constants.TransactionStatus, error)
	AccountToRootAccount(
		ctx context.Context,
		accountUuid [16]byte,
		amount uint64,
	) ([16]byte, constants.TransactionStatus, error)
	GetAllAccountTransfers(
		ctx context.Context,
		accountUuid [16]byte,
	) ([]tb.Transfer, constants.TransactionStatus, error)
	GetAllBudgetTransfers(
		ctx context.Context,
		budgetUuid [16]byte,
	) ([]tb.Transfer, constants.TransactionStatus, error)
}

// NewWallet describes a real account or virtual budget to create.
type NewWallet struct {
	Kind       constants.AccountType // constants.ACCOUNT or constants.BUDGET
	Name       string
	OwnerType  pb.OwnerType
	OwnerID    [16]byte
	SocietyID  [16]byte
	HasSociety bool
}

// WalletDetails is the stored metadata of an account or budget.
type WalletDetails struct {
	ID         [16]byte
	Name       string
	OwnerType  pb.OwnerType
	OwnerID    [16]byte
	WalletType pb.WalletType
	SocietyID  [16]byte
	HasSociety bool
	Archived   bool
}

// CreateWallet creates the wallet in Postgres (metadata) and TigerBeetle
// (balances) under a freshly generated id.
func (MMS MoneyModuleService) CreateWallet(
	ctx context.Context,
	w NewWallet,
) (WalletDetails, error) {
	name, err := normalizeDisplayName(w.Name, ErrInvalidWalletName)
	if err != nil {
		return WalletDetails{}, err
	}
	if w.OwnerID == ([16]byte{}) {
		return WalletDetails{}, ErrInvalidOwner
	}
	ownerType, err := toDBOwnerType(w.OwnerType)
	if err != nil {
		return WalletDetails{}, err
	}

	dbType, ledger, code := db.AccountTypeREAL, constants.RealAccountLedger, constants.RealAccountCode
	walletType := pb.WalletType_ACCOUNT
	if w.Kind == constants.BUDGET {
		dbType, ledger, code = db.AccountTypeVIRTUAL, constants.VirtualAccountLedger, constants.VirtualAccountCode
		walletType = pb.WalletType_BUDGET
	}

	caller := requestctx.CallerFrom(ctx)
	if caller.Scoped && (!w.HasSociety || w.SocietyID != caller.SocietyID) {
		return WalletDetails{}, ErrSocietyMismatch
	}
	if w.HasSociety {
		if MMS.Societies == nil {
			return WalletDetails{}, ErrSocietyNotFound
		}
		soc, err := MMS.Societies.GetSociety(ctx, w.SocietyID)
		if errors.Is(err, repository.ErrNotFound) {
			return WalletDetails{}, ErrSocietyNotFound
		}
		if err != nil {
			return WalletDetails{}, err
		}
		if soc.Archived {
			return WalletDetails{}, ErrSocietyArchived
		}
	}

	id := MMS.newID()
	// Create the TigerBeetle ledger account before inserting metadata into
	// Postgres: if TigerBeetle fails, Postgres and the account cache never
	// retain a ghost account that would cause postgres/tigerbeetle desync on
	// subsequent transfers.
	//
	// User accounts and budgets are credit-normal (balance = credits - debits).
	// Setting DebitsMustNotExceedCredits guarantees TigerBeetle rejects any transfer
	// that would push the balance below 0 (world/liquidity pool accounts use Flags: 0).
	results, err := MMS.Tb.CreateAccounts([]tb.Account{{
		ID:     tb.BytesToUint128(id),
		Ledger: ledger,
		Code:   code,
		Flags:  tb.AccountFlags{DebitsMustNotExceedCredits: true}.ToUint16(),
	}})
	if err != nil {
		return WalletDetails{}, fmt.Errorf("create wallet ledger account: %w", err)
	}
	for _, res := range results {
		if res.Status != tb.AccountCreated {
			return WalletDetails{}, fmt.Errorf(
				"create wallet ledger account: %s", res.Status.String(),
			)
		}
	}

	err = MMS.queries().CreateAccount(ctx, db.CreateAccountParams{
		ID:          pgtype.UUID{Bytes: id, Valid: true},
		AccountType: db.NullAccountType{AccountType: dbType, Valid: true},
		AccountName: name,
		OwnerType:   ownerType,
		OwnerID:     pgtype.UUID{Bytes: w.OwnerID, Valid: true},
		SocietyID:   pgtype.UUID{Bytes: w.SocietyID, Valid: w.HasSociety},
	})
	if err != nil {
		return WalletDetails{}, fmt.Errorf("create wallet metadata: %w", err)
	}

	return WalletDetails{
		ID:         id,
		Name:       name,
		OwnerType:  w.OwnerType,
		OwnerID:    w.OwnerID,
		WalletType: walletType,
		SocietyID:  w.SocietyID,
		HasSociety: w.HasSociety,
	}, nil
}

func toDBOwnerType(t pb.OwnerType) (db.OwnerType, error) {
	switch t {
	case pb.OwnerType_USER:
		return db.OwnerTypeUSER, nil
	case pb.OwnerType_ORG:
		return db.OwnerTypeORGANISATION, nil
	default:
		return "", ErrInvalidOwnerType
	}
}

// toProtoOwnerType maps a stored owner type to the API enum. System accounts
// (PLATFORM, WORLD) have no API representation; ok is false for them. Since
// owner_type comes from stored data that a request can reach by id, callers
// return an error rather than letting an unexpected value panic.
func toProtoOwnerType(t db.OwnerType) (pb.OwnerType, bool) {
	switch t {
	case db.OwnerTypeUSER:
		return pb.OwnerType_USER, true
	case db.OwnerTypeORGANISATION:
		return pb.OwnerType_ORG, true
	default:
		return pb.OwnerType_USER, false
	}
}

// ReadWallet returns wallet metadata. Wallets outside a scoped caller's
// society are reported as not found.
func (MMS MoneyModuleService) ReadWallet(
	ctx context.Context,
	id [16]byte,
) (WalletDetails, error) {
	account, err := MMS.queries().ReadAccount(ctx, pgtype.UUID{Bytes: id, Valid: true})
	if errors.Is(err, pgx.ErrNoRows) {
		return WalletDetails{}, ErrAccountNotFound
	}
	if err != nil {
		return WalletDetails{}, err
	}
	caller := requestctx.CallerFrom(ctx)
	if !caller.CanAccess(account.SocietyID.Bytes, account.SocietyID.Valid) {
		return WalletDetails{}, ErrAccountNotFound
	}

	ownerType, ok := toProtoOwnerType(account.OwnerType)
	if !ok {
		// A PLATFORM/WORLD system account (e.g. a liquidity pool), reachable
		// by its seeded id. It is not a user-facing wallet: report not found
		// rather than leaking its existence or failing the request.
		return WalletDetails{}, ErrAccountNotFound
	}

	walletType := pb.WalletType_ACCOUNT
	if account.AccountType.Valid && account.AccountType.AccountType == db.AccountTypeVIRTUAL {
		walletType = pb.WalletType_BUDGET
	}
	return WalletDetails{
		ID:         id,
		Name:       account.AccountName,
		OwnerType:  ownerType,
		OwnerID:    account.OwnerID.Bytes,
		WalletType: walletType,
		SocietyID:  account.SocietyID.Bytes,
		HasSociety: account.SocietyID.Valid,
		Archived:   account.ArchivedAt.Valid,
	}, nil
}

// ErrUnimplemented is returned by operations the module does not support yet.
var ErrUnimplemented = errors.New("not implemented")

func (MMS MoneyModuleService) UpdateAccount(
	ctx context.Context,
	uuid [16]byte,
	ownerType string,
	owerId [16]byte,
	walletName string,
	accountType constants.AccountType,
) error {
	return ErrUnimplemented
}

// ArchiveWallet soft-archives a wallet the caller can see and returns its
// updated metadata.
func (MMS MoneyModuleService) ArchiveWallet(
	ctx context.Context,
	id [16]byte,
) (WalletDetails, error) {
	if _, err := MMS.ReadWallet(ctx, id); err != nil {
		return WalletDetails{}, err
	}
	if err := MMS.queries().ArchiveAccount(ctx, pgtype.UUID{Bytes: id, Valid: true}); err != nil {
		return WalletDetails{}, err
	}
	return MMS.ReadWallet(ctx, id)
}

// --- Public Transaction Methods ---

// Transfer from two accounts (i.e two accounts within the real ledger)
func (MMS MoneyModuleService) AccountToAccount(
	ctx context.Context,
	payer [16]byte,
	payee [16]byte,
	amount uint64,
) ([16]byte, constants.TransactionStatus, error) {
	return MMS.sameLedgerTransfer(
		ctx,
		payer,
		payee,
		amount,
		db.AccountTypeREAL,
		constants.RealAccountLedger,
		constants.RealAccountCode,
	)
}

// Transfer from two budgets (i.e two accounts within the virtual ledger)
func (MMS MoneyModuleService) BudgetToBudget(
	ctx context.Context,
	payer [16]byte,
	payee [16]byte,
	amount uint64,
) ([16]byte, constants.TransactionStatus, error) {
	return MMS.sameLedgerTransfer(
		ctx,
		payer,
		payee,
		amount,
		db.AccountTypeVIRTUAL,
		constants.VirtualAccountLedger,
		constants.VirtualAccountCode,
	)
}

// Transfer from account to budget, note we go over a ledger for this
func (MMS MoneyModuleService) AccountToBudget(
	ctx context.Context,
	accountUuid [16]byte,
	budgetUuid [16]byte,
	amount uint64,
) ([16]byte, constants.TransactionStatus, error) {
	return MMS.crossLedgerTransfer(
		ctx,
		ledgerEndpoint{
			id:     accountUuid,
			typ:    db.AccountTypeREAL,
			ledger: constants.RealAccountLedger,
			code:   constants.RealAccountCode,
			poolID: constants.GetRealLedgerLiquidityBookId(),
		},
		ledgerEndpoint{
			id:     budgetUuid,
			typ:    db.AccountTypeVIRTUAL,
			ledger: constants.VirtualAccountLedger,
			code:   constants.VirtualAccountCode,
			poolID: constants.GetVirtualLedgerLiquidityBookId(),
		},
		amount,
	)
}

// Transfer from budget to account, note we go over a ledger for this
func (MMS MoneyModuleService) BudgetToAccount(
	ctx context.Context,
	accountUuid [16]byte,
	budgetUuid [16]byte,
	amount uint64,
) ([16]byte, constants.TransactionStatus, error) {
	return MMS.crossLedgerTransfer(
		ctx,
		ledgerEndpoint{
			id:     budgetUuid,
			typ:    db.AccountTypeVIRTUAL,
			ledger: constants.VirtualAccountLedger,
			code:   constants.VirtualAccountCode,
			poolID: constants.GetVirtualLedgerLiquidityBookId(),
		},
		ledgerEndpoint{
			id:     accountUuid,
			typ:    db.AccountTypeREAL,
			ledger: constants.RealAccountLedger,
			code:   constants.RealAccountCode,
			poolID: constants.GetRealLedgerLiquidityBookId(),
		},
		amount,
	)
}

func (MMS MoneyModuleService) RootAccountToAccount(
	ctx context.Context,
	accountUuid [16]byte,
	amount uint64,
) ([16]byte, constants.TransactionStatus, error) {
	return MMS.sameLedgerTransfer(
		ctx,
		constants.GetRealLedgerWorldBookId().Bytes(),
		accountUuid,
		amount,
		db.AccountTypeREAL,
		constants.RealAccountLedger,
		constants.RealAccountCode,
	)
}

func (MMS MoneyModuleService) AccountToRootAccount(
	ctx context.Context,
	accountUuid [16]byte,
	amount uint64,
) ([16]byte, constants.TransactionStatus, error) {
	return MMS.sameLedgerTransfer(
		ctx,
		accountUuid,
		constants.GetRealLedgerWorldBookId().Bytes(),
		amount,
		db.AccountTypeREAL,
		constants.RealAccountLedger,
		constants.RealAccountCode,
	)
}

func (MMS MoneyModuleService) GetAllAccountTransfers(
	ctx context.Context,
	accountUuid [16]byte,
) ([]tb.Transfer, constants.TransactionStatus, error) {
	return MMS.getAccountTransfers(ctx, accountUuid, db.AccountTypeREAL, "account")
}

func (MMS MoneyModuleService) GetAllBudgetTransfers(
	ctx context.Context,
	budgetUuid [16]byte,
) ([]tb.Transfer, constants.TransactionStatus, error) {
	return MMS.getAccountTransfers(ctx, budgetUuid, db.AccountTypeVIRTUAL, "budget")
}

// --- Shared Transaction Helpers ---

type ledgerEndpoint struct {
	id     [16]byte
	typ    db.AccountType
	ledger uint32
	code   uint16
	poolID tb.Uint128
}

func (MMS MoneyModuleService) getAccountTransfers(
	ctx context.Context,
	id [16]byte,
	expectedType db.AccountType,
	role string,
) ([]tb.Transfer, constants.TransactionStatus, error) {
	status, err := MMS.validateAccount(
		ctx,
		id,
		expectedType,
		role,
		constants.TransactionAccountNotFound,
		constants.TransactionAccountArchived,
	)
	if err != nil {
		return nil, status, err
	}
	if caller := requestctx.CallerFrom(ctx); caller.Scoped {
		// Transfer history is society-owned data: hide other societies'
		// accounts exactly as if they did not exist.
		details, err := MMS.queries().ReadAccount(ctx, pgtype.UUID{Bytes: id, Valid: true})
		if err != nil {
			return nil, constants.TransactionInternalError,
				fmt.Errorf("failed to read %s account: %w", role, err)
		}
		if !caller.CanAccess(details.SocietyID.Bytes, details.SocietyID.Valid) {
			return nil, constants.TransactionAccountNotFound,
				fmt.Errorf("%s account not found", role)
		}
	}

	transfers, err := MMS.Tb.GetAccountTransfers(tb.AccountFilter{
		AccountID: tb.BytesToUint128(id),
		Limit:     accountTransfersLimit,
		// Reversed returns the newest transfers first. Without it the oldest
		// come first, so once an account passes the limit its most recent
		// transfers are silently dropped from the response.
		Flags: tb.AccountFilterFlags{
			Debits:   true,
			Credits:  true,
			Reversed: true,
		}.ToUint32(),
	})
	if err != nil {
		return nil,
			constants.TransactionInternalError,
			fmt.Errorf("failed to fetch %s transfers: %w", role, err)
	}
	return transfers, constants.TransactionSuccess, nil
}

// helper to validate that a transfer has valid arguments
func validateTransferArgs(
	payer, payee [16]byte,
	amount uint64,
) (constants.TransactionStatus, error) {
	if amount == 0 {
		return constants.TransactionInvalidAmount,
			errors.New("transfer amount must be greater than zero")
	}
	if payer == payee {
		return constants.TransactionSameAccount,
			errors.New("payer and payee accounts must be different")
	}
	return constants.TransactionSuccess, nil
}

// helper to check that an account/budget exists, is not archived,
// and matches expectedType
func (MMS MoneyModuleService) validateAccount(
	ctx context.Context,
	id [16]byte,
	expectedType db.AccountType,
	role string,
	notFoundStatus constants.TransactionStatus,
	archivedStatus constants.TransactionStatus,
) (constants.TransactionStatus, error) {
	pgID := pgtype.UUID{Bytes: id, Valid: true}
	details, err := MMS.queries().ReadAccount(ctx, pgID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return notFoundStatus, fmt.Errorf("%s account not found: %w", role, err)
		}
		return constants.TransactionInternalError,
			fmt.Errorf("failed to read %s account: %w", role, err)
	}
	if details.ArchivedAt.Valid {
		return archivedStatus, fmt.Errorf("%s account is archived", role)
	}
	if !details.AccountType.Valid {
		return constants.TransactionInternalError,
			fmt.Errorf("invariant violation: %s account_type is NULL in postgres", role)
	}
	if details.AccountType.AccountType != expectedType {
		return constants.TransactionInvalidAccountType, fmt.Errorf(
			"%s account has invalid type %s (expected %s)",
			role,
			details.AccountType.AccountType,
			expectedType,
		)
	}
	return constants.TransactionSuccess, nil
}

func (MMS MoneyModuleService) readLiquidityPool(
	ctx context.Context,
	id tb.Uint128,
	label string,
) (db.Account, constants.TransactionStatus, error) {
	pgID := pgtype.UUID{Bytes: id.Bytes(), Valid: true}
	pool, err := MMS.queries().ReadAccount(ctx, pgID)
	if err != nil {
		return db.Account{}, constants.TransactionInternalError,
			fmt.Errorf("invariant violation: %s liquidity pool missing in postgres: %w", label, err)
	}
	return pool, constants.TransactionSuccess, nil
}

func (MMS MoneyModuleService) sameLedgerTransfer(
	ctx context.Context,
	payer, payee [16]byte,
	amount uint64,
	expectedType db.AccountType,
	ledger uint32,
	code uint16,
) ([16]byte, constants.TransactionStatus, error) {
	if status, err := validateTransferArgs(payer, payee, amount); err != nil {
		return [16]byte{}, status, err
	}
	status, err := MMS.validateAccount(
		ctx,
		payer,
		expectedType,
		"payer",
		constants.TransactionPayerNotFound,
		constants.TransactionPayerArchived,
	)
	if err != nil {
		return [16]byte{}, status, err
	}
	status, err = MMS.validateAccount(
		ctx,
		payee,
		expectedType,
		"payee",
		constants.TransactionPayeeNotFound,
		constants.TransactionPayeeArchived,
	)
	if err != nil {
		return [16]byte{}, status, err
	}

	txID := tb.ID()
	status, err = MMS.executeTransfers([]tb.Transfer{
		{
			ID:              txID,
			DebitAccountID:  tb.BytesToUint128(payer),
			CreditAccountID: tb.BytesToUint128(payee),
			Amount:          tb.ToUint128(amount),
			UserData128:     txID,
			Ledger:          ledger,
			Code:            code,
		},
	})
	if err != nil {
		return [16]byte{}, status, err
	}
	return txID.Bytes(), status, nil
}

// Helper to transfer between two ledgers
func (MMS MoneyModuleService) crossLedgerTransfer(
	ctx context.Context,
	from ledgerEndpoint,
	to ledgerEndpoint,
	amount uint64,
) ([16]byte, constants.TransactionStatus, error) {
	// In TigerBeetle, accounts cannot transfer to accounts on other ledgers.
	// Each ledger has a dedicated "liquidity pool" account acting as a bridge.
	// Say we are transferring between accounts A and B in ledgers 1 and 2:
	// we begin by transferring A into ledger 1's liquidity pool; if valid,
	// we transfer from ledger 2's liquidity pool into B.
	// If either transfer is invalid, TigerBeetle rolls back both atomically.
	if status, err := validateTransferArgs(from.id, to.id, amount); err != nil {
		return [16]byte{}, status, err
	}
	status, err := MMS.validateAccount(
		ctx,
		from.id,
		from.typ,
		"payer",
		constants.TransactionPayerNotFound,
		constants.TransactionPayerArchived,
	)
	if err != nil {
		return [16]byte{}, status, err
	}
	fromPool, status, err := MMS.readLiquidityPool(ctx, from.poolID, string(from.typ))
	if err != nil {
		return [16]byte{}, status, err
	}
	toPool, status, err := MMS.readLiquidityPool(ctx, to.poolID, string(to.typ))
	if err != nil {
		return [16]byte{}, status, err
	}
	status, err = MMS.validateAccount(
		ctx,
		to.id,
		to.typ,
		"payee",
		constants.TransactionPayeeNotFound,
		constants.TransactionPayeeArchived,
	)
	if err != nil {
		return [16]byte{}, status, err
	}

	// Shared logical transaction ID stored in UserData128 on both linked legs
	// so both TigerBeetle transfers correlate to a single transaction_id.
	txID := tb.ID()
	status, err = MMS.executeTransfers([]tb.Transfer{
		{
			ID:              tb.ID(),
			DebitAccountID:  tb.BytesToUint128(from.id),
			CreditAccountID: tb.BytesToUint128(fromPool.ID.Bytes),
			Amount:          tb.ToUint128(amount),
			UserData128:     txID,
			Ledger:          from.ledger,
			Code:            from.code,
			// Linked=true links this transfer atomically with the next one.
			Flags: tb.TransferFlags{Linked: true}.ToUint16(),
		},
		{
			ID:              tb.ID(),
			DebitAccountID:  tb.BytesToUint128(toPool.ID.Bytes),
			CreditAccountID: tb.BytesToUint128(to.id),
			Amount:          tb.ToUint128(amount),
			UserData128:     txID,
			Ledger:          to.ledger,
			Code:            to.code,
		},
	})
	if err != nil {
		return [16]byte{}, status, err
	}
	return txID.Bytes(), status, nil
}

func (MMS MoneyModuleService) executeTransfers(
	transfers []tb.Transfer,
) (constants.TransactionStatus, error) {
	results, err := MMS.Tb.CreateTransfers(transfers)
	if err != nil {
		return constants.TransactionInternalError,
			fmt.Errorf("failed to execute tigerbeetle transfer: %w", err)
	}
	if len(results) != len(transfers) {
		return constants.TransactionInternalError, fmt.Errorf(
			"invariant violation: expected %d tigerbeetle transfer results, got %d",
			len(transfers),
			len(results),
		)
	}

	var rootCause tb.CreateTransferStatus
	allCreated := true
	foundCause := false
	for _, res := range results {
		if res.Status != tb.TransferCreated {
			allCreated = false
			if res.Status != tb.TransferLinkedEventFailed && !foundCause {
				rootCause = res.Status
				foundCause = true
			}
		}
	}
	if allCreated {
		return constants.TransactionSuccess, nil
	}
	if !foundCause {
		return constants.TransactionInternalError,
			errors.New("invariant violation: linked transfer failed without root cause")
	}

	switch rootCause {
	case tb.TransferExceedsCredits, tb.TransferExceedsDebits:
		return constants.TransactionInsufficientFunds,
			fmt.Errorf("insufficient funds: %s", rootCause.String())
	case tb.TransferDebitAccountNotFound,
		tb.TransferCreditAccountNotFound,
		tb.TransferDebitAccountAlreadyClosed,
		tb.TransferCreditAccountAlreadyClosed,
		tb.TransferAccountsMustHaveTheSameLedger,
		tb.TransferTransferMustHaveTheSameLedgerAsAccounts:
		return constants.TransactionInternalError,
			fmt.Errorf("postgres/tigerbeetle desync: %s", rootCause.String())
	case tb.TransferAccountsMustBeDifferent,
		tb.TransferExists,
		tb.TransferLinkedEventChainOpen:
		return constants.TransactionInternalError,
			fmt.Errorf("invariant violation: %s", rootCause.String())
	default:
		return constants.TransactionTransferFailed,
			fmt.Errorf("tigerbeetle transfer failed: %s", rootCause.String())
	}
}
