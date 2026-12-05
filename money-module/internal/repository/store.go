package repository

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrNotFound      = errors.New("repository: not found")
	ErrAlreadyExists = errors.New("repository: already exists")
)

const pgUniqueViolation = "23505"

// Audit outcomes, mirrored by the CHECK constraint on audit_log.outcome.
const (
	OutcomeSuccess  = "SUCCESS"
	OutcomeDenied   = "DENIED"
	OutcomeNotFound = "NOT_FOUND"
	OutcomeRejected = "REJECTED"
	OutcomeError    = "ERROR"
)

// AuditEntry is one row of audit_log. It must never carry banking values:
// only who acted, on which record, and how it ended.
type AuditEntry struct {
	Actor        string
	SocietyID    [16]byte
	HasSociety   bool
	Action       string
	ResourceType string
	ResourceID   [16]byte
	HasResource  bool
	Outcome      string
}

// AccountScope is the minimum needed to authorise access to an account.
type AccountScope struct {
	ID         [16]byte
	Type       string // "REAL" or "VIRTUAL"
	SocietyID  [16]byte
	HasSociety bool
	Archived   bool
}

// Society is one row of society.
type Society struct {
	ID       [16]byte
	Name     string
	Archived bool
}

// EncryptedBankDetails is one row of bank_details. The byte slices are
// AES-256-GCM envelopes; this package never sees plaintext.
type EncryptedBankDetails struct {
	AccountID           [16]byte
	BSB                 []byte
	AccountNumber       []byte
	AccountHolderName   []byte
	MaskedAccountNumber string
}

// Store implements the society, bank-details and audit persistence on
// Postgres. Every mutation is written in the same transaction as its audit
// entry, so a change can never land without its audit trail.
type Store struct {
	pool *pgxpool.Pool
}

func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

// dbtx is satisfied by *pgxpool.Pool and pgx.Tx.
type dbtx interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func uuidArg(id [16]byte) pgtype.UUID {
	return pgtype.UUID{Bytes: id, Valid: true}
}

func optionalUUIDArg(id [16]byte, valid bool) pgtype.UUID {
	return pgtype.UUID{Bytes: id, Valid: valid}
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == pgUniqueViolation
}

// --- Audit ---

const insertAudit = `
INSERT INTO audit_log (actor, society_id, action, resource_type, resource_id, outcome)
VALUES ($1, $2, $3, $4, $5, $6)`

func writeAudit(ctx context.Context, db dbtx, e AuditEntry) error {
	_, err := db.Exec(ctx, insertAudit,
		e.Actor,
		optionalUUIDArg(e.SocietyID, e.HasSociety),
		e.Action,
		e.ResourceType,
		optionalUUIDArg(e.ResourceID, e.HasResource),
		e.Outcome,
	)
	if err != nil {
		return fmt.Errorf("write audit entry: %w", err)
	}
	return nil
}

// RecordAudit writes a standalone audit entry (reads, denials, rejections).
func (s *Store) RecordAudit(ctx context.Context, e AuditEntry) error {
	return writeAudit(ctx, s.pool, e)
}

// --- Accounts ---

const selectAccountScope = `
SELECT account_type::text, society_id, archived_at IS NOT NULL
FROM account
WHERE id = $1`

func (s *Store) GetAccountScope(ctx context.Context, id [16]byte) (AccountScope, error) {
	scope := AccountScope{ID: id}
	var society pgtype.UUID
	err := s.pool.QueryRow(ctx, selectAccountScope, uuidArg(id)).
		Scan(&scope.Type, &society, &scope.Archived)
	if errors.Is(err, pgx.ErrNoRows) {
		return AccountScope{}, ErrNotFound
	}
	if err != nil {
		return AccountScope{}, fmt.Errorf("read account scope: %w", err)
	}
	scope.SocietyID, scope.HasSociety = society.Bytes, society.Valid
	return scope, nil
}

// --- Societies ---

const (
	insertSociety = `INSERT INTO society (id, name) VALUES ($1, $2)`
	selectSociety = `
SELECT name, archived_at IS NOT NULL
FROM society
WHERE id = $1`
	archiveSociety = `
UPDATE society
SET archived_at = COALESCE(archived_at, NOW())
WHERE id = $1
RETURNING name`
	purgeSocietyBankDetails = `
DELETE FROM bank_details bd
USING account a
WHERE bd.account_id = a.id AND a.society_id = $1
RETURNING bd.account_id`
	selectSocietyAccountIDs = `
SELECT id
FROM account
WHERE society_id = $1
ORDER BY id`
)

func (s *Store) CreateSociety(ctx context.Context, soc Society, audit AuditEntry) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, insertSociety, uuidArg(soc.ID), soc.Name); err != nil {
			if isUniqueViolation(err) {
				return ErrAlreadyExists
			}
			return fmt.Errorf("insert society: %w", err)
		}
		return writeAudit(ctx, tx, audit)
	})
}

func (s *Store) GetSociety(ctx context.Context, id [16]byte) (Society, error) {
	soc := Society{ID: id}
	err := s.pool.QueryRow(ctx, selectSociety, uuidArg(id)).Scan(&soc.Name, &soc.Archived)
	if errors.Is(err, pgx.ErrNoRows) {
		return Society{}, ErrNotFound
	}
	if err != nil {
		return Society{}, fmt.Errorf("read society: %w", err)
	}
	return soc, nil
}

// ArchiveSociety marks the society archived and permanently erases the bank
// details of every account in it (APP 11.2), auditing each erasure.
// Re-archiving is idempotent. It returns the ids of the purged records.
func (s *Store) ArchiveSociety(
	ctx context.Context,
	id [16]byte,
	audit AuditEntry,
	purgeAudit AuditEntry,
) (Society, [][16]byte, error) {
	soc := Society{ID: id, Archived: true}
	var purged [][16]byte
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		err := tx.QueryRow(ctx, archiveSociety, uuidArg(id)).Scan(&soc.Name)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("archive society: %w", err)
		}

		rows, err := tx.Query(ctx, purgeSocietyBankDetails, uuidArg(id))
		if err != nil {
			return fmt.Errorf("purge society bank details: %w", err)
		}
		purged, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) ([16]byte, error) {
			var accountID pgtype.UUID
			err := row.Scan(&accountID)
			return accountID.Bytes, err
		})
		if err != nil {
			return fmt.Errorf("purge society bank details: %w", err)
		}

		for _, accountID := range purged {
			entry := purgeAudit
			entry.ResourceID, entry.HasResource = accountID, true
			if err := writeAudit(ctx, tx, entry); err != nil {
				return err
			}
		}
		return writeAudit(ctx, tx, audit)
	})
	if err != nil {
		return Society{}, nil, err
	}
	return soc, purged, nil
}

func (s *Store) ListSocietyAccountIDs(ctx context.Context, id [16]byte) ([][16]byte, error) {
	rows, err := s.pool.Query(ctx, selectSocietyAccountIDs, uuidArg(id))
	if err != nil {
		return nil, fmt.Errorf("list society accounts: %w", err)
	}
	ids, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) ([16]byte, error) {
		var accountID pgtype.UUID
		err := row.Scan(&accountID)
		return accountID.Bytes, err
	})
	if err != nil {
		return nil, fmt.Errorf("list society accounts: %w", err)
	}
	return ids, nil
}

// --- Bank details ---

const (
	insertBankDetails = `
INSERT INTO bank_details (
    account_id, bsb_enc, account_number_enc, account_holder_name_enc, account_number_masked
)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (account_id) DO NOTHING`
	updateBankDetails = `
UPDATE bank_details
SET bsb_enc = $2,
    account_number_enc = $3,
    account_holder_name_enc = $4,
    account_number_masked = $5,
    updated_at = NOW()
WHERE account_id = $1`
	selectBankDetails = `
SELECT bsb_enc, account_number_enc, account_holder_name_enc, account_number_masked
FROM bank_details
WHERE account_id = $1`
	deleteBankDetails = `DELETE FROM bank_details WHERE account_id = $1`
)

func (s *Store) CreateBankDetails(
	ctx context.Context,
	rec EncryptedBankDetails,
	audit AuditEntry,
) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, insertBankDetails,
			uuidArg(rec.AccountID),
			rec.BSB,
			rec.AccountNumber,
			rec.AccountHolderName,
			rec.MaskedAccountNumber,
		)
		if err != nil {
			return fmt.Errorf("insert bank details: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return ErrAlreadyExists
		}
		return writeAudit(ctx, tx, audit)
	})
}

func (s *Store) UpdateBankDetails(
	ctx context.Context,
	rec EncryptedBankDetails,
	audit AuditEntry,
) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, updateBankDetails,
			uuidArg(rec.AccountID),
			rec.BSB,
			rec.AccountNumber,
			rec.AccountHolderName,
			rec.MaskedAccountNumber,
		)
		if err != nil {
			return fmt.Errorf("update bank details: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return ErrNotFound
		}
		return writeAudit(ctx, tx, audit)
	})
}

func (s *Store) GetBankDetails(
	ctx context.Context,
	accountID [16]byte,
) (EncryptedBankDetails, error) {
	rec := EncryptedBankDetails{AccountID: accountID}
	err := s.pool.QueryRow(ctx, selectBankDetails, uuidArg(accountID)).Scan(
		&rec.BSB,
		&rec.AccountNumber,
		&rec.AccountHolderName,
		&rec.MaskedAccountNumber,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return EncryptedBankDetails{}, ErrNotFound
	}
	if err != nil {
		return EncryptedBankDetails{}, fmt.Errorf("read bank details: %w", err)
	}
	return rec, nil
}

// DeleteBankDetails permanently erases the record (hard delete, APP 11.2).
// Ledger history in TigerBeetle is not touched.
func (s *Store) DeleteBankDetails(
	ctx context.Context,
	accountID [16]byte,
	audit AuditEntry,
) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, deleteBankDetails, uuidArg(accountID))
		if err != nil {
			return fmt.Errorf("delete bank details: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return ErrNotFound
		}
		return writeAudit(ctx, tx, audit)
	})
}
