package service

import (
	"context"
	"errors"
	"log/slog"

	"money-module/internal/repository"
	"money-module/internal/requestctx"
)

// Errors returned by the society, wallet and bank-details services. Their
// messages are safe to show to API clients: none of them carry submitted
// values or banking details.
var (
	ErrAccountNotFound      = errors.New("account not found")
	ErrAccountArchived      = errors.New("account is archived")
	ErrSocietyNotFound      = errors.New("society not found")
	ErrSocietyArchived      = errors.New("society is archived")
	ErrSocietyMismatch      = errors.New("society_id does not match the caller's society")
	ErrInvalidSocietyName   = errors.New("society name must be 1-200 printable characters")
	ErrInvalidWalletName    = errors.New("wallet name must be 1-200 printable characters")
	ErrInvalidOwner         = errors.New("owner_id must be a 16-byte UUID")
	ErrInvalidOwnerType     = errors.New("owner_type is not supported")
	ErrNotRealAccount       = errors.New("bank details can only be attached to real accounts")
	ErrBankDetailsNotFound  = errors.New("bank details not found")
	ErrBankDetailsExist     = errors.New("bank details already exist for this account")
	ErrBankDetailsDisabled  = errors.New("bank details storage is not configured")
	ErrSocietyScopeRequired = errors.New("x-society-id metadata is required")
)

// Audit vocabulary.
const (
	resourceSociety     = "society"
	resourceBankDetails = "bank_details"

	actionSocietyCreate    = "society.create"
	actionSocietyArchive   = "society.archive"
	actionSocietyTransfers = "society.transfers.read"
	actionBankCreate       = "bank_details.create"
	actionBankRead         = "bank_details.read"
	actionBankUpdate       = "bank_details.update"
	actionBankPurge        = "bank_details.purge"
)

// auditRecorder is the part of the store used for standalone audit entries.
type auditRecorder interface {
	RecordAudit(ctx context.Context, e repository.AuditEntry) error
}

func newAuditEntry(
	caller requestctx.Caller,
	action, resourceType string,
	resourceID [16]byte,
	societyID [16]byte,
	hasSociety bool,
	outcome string,
) repository.AuditEntry {
	return repository.AuditEntry{
		Actor:        caller.Actor,
		SocietyID:    societyID,
		HasSociety:   hasSociety,
		Action:       action,
		ResourceType: resourceType,
		ResourceID:   resourceID,
		HasResource:  true,
		Outcome:      outcome,
	}
}

// recordOutcome writes an audit entry for a request that did not change any
// data (a read, a denial or a rejection). Failing to audit a refusal must not
// turn it into a success, so the error is logged rather than returned.
func recordOutcome(ctx context.Context, store auditRecorder, e repository.AuditEntry) {
	if err := store.RecordAudit(ctx, e); err != nil {
		slog.ErrorContext(ctx, "audit write failed",
			"action", e.Action,
			"resource_type", e.ResourceType,
			"outcome", e.Outcome,
			"err", err,
		)
	}
}
