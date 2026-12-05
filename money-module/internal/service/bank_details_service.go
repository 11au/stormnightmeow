package service

import (
	"context"
	"errors"
	"fmt"

	"money-module/internal/banking"
	"money-module/internal/repository"
	"money-module/internal/requestctx"
	"money-module/internal/security/fieldcrypt"
)

const bankDetailsTable = "bank_details"

// BankDetailsStore is the persistence the bank-details service needs.
// Mutations take the audit entry so the store can commit both atomically.
type BankDetailsStore interface {
	auditRecorder
	GetAccountScope(ctx context.Context, id [16]byte) (repository.AccountScope, error)
	GetBankDetails(ctx context.Context, accountID [16]byte) (repository.EncryptedBankDetails, error)
	CreateBankDetails(ctx context.Context, rec repository.EncryptedBankDetails, audit repository.AuditEntry) error
	UpdateBankDetails(ctx context.Context, rec repository.EncryptedBankDetails, audit repository.AuditEntry) error
	DeleteBankDetails(ctx context.Context, accountID [16]byte, audit repository.AuditEntry) error
}

// FieldCipher seals and opens individual column values.
type FieldCipher interface {
	SealString(plaintext string, aad []byte) ([]byte, error)
	OpenString(envelope, aad []byte) (string, error)
}

// BankDetails is the client-facing view: the account number is only ever
// returned masked.
type BankDetails struct {
	AccountID           [16]byte
	BSB                 string // "NNN-NNN"
	MaskedAccountNumber string // "****5678"
	AccountHolderName   string
}

// BankDetailsService manages encrypted banking details for real accounts.
type BankDetailsService struct {
	Store BankDetailsStore
	// Cipher is nil when MM_BANK_ENCRYPTION_KEY is not configured; every
	// operation then fails with ErrBankDetailsDisabled and nothing is stored.
	Cipher FieldCipher
	// RequireSocietyScope rejects callers that do not send x-society-id.
	RequireSocietyScope bool
}

func (s *BankDetailsService) Create(
	ctx context.Context,
	accountID [16]byte,
	bsb, accountNumber, holderName string,
) (BankDetails, error) {
	return s.write(ctx, actionBankCreate, accountID, bsb, accountNumber, holderName)
}

func (s *BankDetailsService) Update(
	ctx context.Context,
	accountID [16]byte,
	bsb, accountNumber, holderName string,
) (BankDetails, error) {
	return s.write(ctx, actionBankUpdate, accountID, bsb, accountNumber, holderName)
}

func (s *BankDetailsService) write(
	ctx context.Context,
	action string,
	accountID [16]byte,
	bsb, accountNumber, holderName string,
) (BankDetails, error) {
	caller, scope, err := s.authorize(ctx, action, accountID)
	if err != nil {
		return BankDetails{}, err
	}
	audit := func(outcome string) repository.AuditEntry {
		return newAuditEntry(caller, action, resourceBankDetails, accountID,
			scope.SocietyID, scope.HasSociety, outcome)
	}

	if scope.Type != "REAL" {
		recordOutcome(ctx, s.Store, audit(repository.OutcomeRejected))
		return BankDetails{}, ErrNotRealAccount
	}
	if scope.Archived {
		recordOutcome(ctx, s.Store, audit(repository.OutcomeRejected))
		return BankDetails{}, ErrAccountArchived
	}

	details, err := banking.Parse(bsb, accountNumber, holderName)
	if err != nil {
		recordOutcome(ctx, s.Store, audit(repository.OutcomeRejected))
		return BankDetails{}, err
	}

	rec, err := s.seal(accountID, details)
	if err != nil {
		recordOutcome(ctx, s.Store, audit(repository.OutcomeError))
		return BankDetails{}, err
	}

	if action == actionBankCreate {
		err = s.Store.CreateBankDetails(ctx, rec, audit(repository.OutcomeSuccess))
	} else {
		err = s.Store.UpdateBankDetails(ctx, rec, audit(repository.OutcomeSuccess))
	}
	switch {
	case errors.Is(err, repository.ErrAlreadyExists):
		recordOutcome(ctx, s.Store, audit(repository.OutcomeRejected))
		return BankDetails{}, ErrBankDetailsExist
	case errors.Is(err, repository.ErrNotFound):
		recordOutcome(ctx, s.Store, audit(repository.OutcomeNotFound))
		return BankDetails{}, ErrBankDetailsNotFound
	case err != nil:
		recordOutcome(ctx, s.Store, audit(repository.OutcomeError))
		return BankDetails{}, err
	}

	return BankDetails{
		AccountID:           accountID,
		BSB:                 banking.FormatBSB(details.BSB),
		MaskedAccountNumber: rec.MaskedAccountNumber,
		AccountHolderName:   details.AccountHolderName,
	}, nil
}

// Read decrypts and returns the bank details. The read itself is audited
// and fails closed: if the audit entry cannot be written, nothing is
// returned.
func (s *BankDetailsService) Read(ctx context.Context, accountID [16]byte) (BankDetails, error) {
	caller, scope, err := s.authorize(ctx, actionBankRead, accountID)
	if err != nil {
		return BankDetails{}, err
	}
	audit := func(outcome string) repository.AuditEntry {
		return newAuditEntry(caller, actionBankRead, resourceBankDetails, accountID,
			scope.SocietyID, scope.HasSociety, outcome)
	}

	rec, err := s.Store.GetBankDetails(ctx, accountID)
	if errors.Is(err, repository.ErrNotFound) {
		recordOutcome(ctx, s.Store, audit(repository.OutcomeNotFound))
		return BankDetails{}, ErrBankDetailsNotFound
	}
	if err != nil {
		recordOutcome(ctx, s.Store, audit(repository.OutcomeError))
		return BankDetails{}, err
	}

	bsb, err := s.Cipher.OpenString(rec.BSB, columnAAD("bsb", accountID))
	if err != nil {
		recordOutcome(ctx, s.Store, audit(repository.OutcomeError))
		return BankDetails{}, fmt.Errorf("decrypt bsb: %w", err)
	}
	holder, err := s.Cipher.OpenString(rec.AccountHolderName, columnAAD("account_holder_name", accountID))
	if err != nil {
		recordOutcome(ctx, s.Store, audit(repository.OutcomeError))
		return BankDetails{}, fmt.Errorf("decrypt account holder name: %w", err)
	}
	// The account number is never decrypted for reads: only its masked form
	// leaves the service.

	if err := s.Store.RecordAudit(ctx, audit(repository.OutcomeSuccess)); err != nil {
		return BankDetails{}, err
	}
	return BankDetails{
		AccountID:           accountID,
		BSB:                 banking.FormatBSB(bsb),
		MaskedAccountNumber: rec.MaskedAccountNumber,
		AccountHolderName:   holder,
	}, nil
}

// Purge permanently erases the bank details (APP 11.2). It is allowed on
// archived accounts: erasure must always be possible.
func (s *BankDetailsService) Purge(ctx context.Context, accountID [16]byte) error {
	caller, scope, err := s.authorize(ctx, actionBankPurge, accountID)
	if err != nil {
		return err
	}
	audit := func(outcome string) repository.AuditEntry {
		return newAuditEntry(caller, actionBankPurge, resourceBankDetails, accountID,
			scope.SocietyID, scope.HasSociety, outcome)
	}

	err = s.Store.DeleteBankDetails(ctx, accountID, audit(repository.OutcomeSuccess))
	if errors.Is(err, repository.ErrNotFound) {
		recordOutcome(ctx, s.Store, audit(repository.OutcomeNotFound))
		return ErrBankDetailsNotFound
	}
	if err != nil {
		recordOutcome(ctx, s.Store, audit(repository.OutcomeError))
		return err
	}
	return nil
}

// authorize loads the account and checks the caller may act on it. Accounts
// in another society are reported exactly like missing accounts, so a
// scoped caller cannot probe for other societies' records.
func (s *BankDetailsService) authorize(
	ctx context.Context,
	action string,
	accountID [16]byte,
) (requestctx.Caller, repository.AccountScope, error) {
	caller := requestctx.CallerFrom(ctx)
	if s.Cipher == nil {
		return caller, repository.AccountScope{}, ErrBankDetailsDisabled
	}
	if s.RequireSocietyScope && !caller.Scoped {
		recordOutcome(ctx, s.Store, newAuditEntry(caller, action, resourceBankDetails,
			accountID, [16]byte{}, false, repository.OutcomeDenied))
		return caller, repository.AccountScope{}, ErrSocietyScopeRequired
	}

	scope, err := s.Store.GetAccountScope(ctx, accountID)
	if errors.Is(err, repository.ErrNotFound) {
		recordOutcome(ctx, s.Store, newAuditEntry(caller, action, resourceBankDetails,
			accountID, caller.SocietyID, caller.Scoped, repository.OutcomeNotFound))
		return caller, repository.AccountScope{}, ErrAccountNotFound
	}
	if err != nil {
		return caller, repository.AccountScope{}, err
	}
	if !caller.CanAccess(scope.SocietyID, scope.HasSociety) {
		recordOutcome(ctx, s.Store, newAuditEntry(caller, action, resourceBankDetails,
			accountID, caller.SocietyID, caller.Scoped, repository.OutcomeDenied))
		return caller, repository.AccountScope{}, ErrAccountNotFound
	}
	return caller, scope, nil
}

func (s *BankDetailsService) seal(
	accountID [16]byte,
	d banking.Details,
) (repository.EncryptedBankDetails, error) {
	bsb, err := s.Cipher.SealString(d.BSB, columnAAD("bsb", accountID))
	if err != nil {
		return repository.EncryptedBankDetails{}, fmt.Errorf("encrypt bsb: %w", err)
	}
	number, err := s.Cipher.SealString(d.AccountNumber, columnAAD("account_number", accountID))
	if err != nil {
		return repository.EncryptedBankDetails{}, fmt.Errorf("encrypt account number: %w", err)
	}
	holder, err := s.Cipher.SealString(d.AccountHolderName, columnAAD("account_holder_name", accountID))
	if err != nil {
		return repository.EncryptedBankDetails{}, fmt.Errorf("encrypt account holder name: %w", err)
	}
	return repository.EncryptedBankDetails{
		AccountID:           accountID,
		BSB:                 bsb,
		AccountNumber:       number,
		AccountHolderName:   holder,
		MaskedAccountNumber: banking.MaskAccountNumber(d.AccountNumber),
	}, nil
}

func columnAAD(column string, accountID [16]byte) []byte {
	return fieldcrypt.ColumnAAD(bankDetailsTable, column, accountID)
}
