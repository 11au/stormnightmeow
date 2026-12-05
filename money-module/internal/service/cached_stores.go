package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	db "money-module/db/postgres/generated"
	"money-module/internal/cache"
	constants "money-module/internal/config"
	"money-module/internal/repository"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
)

// Default cache sizes. An account entry is roughly 250 bytes, so the
// defaults stay around 50 MB at worst on the 4 GiB VM.
const (
	DefaultAccountCacheEntries = 200_000
	DefaultSocietyCacheEntries = 20_000
)

// The caches below are write-through: every write goes to Postgres first
// and only then updates memory, and misses read from Postgres. Postgres
// stays the source of truth, so a restart only empties the cache.
//
// They are correct for a single money_module process (the deployed
// topology). Running several replicas would need cross-process
// invalidation before enabling them.

// SocietyAccountIndex keeps cached society -> account ID listings in sync when
// accounts are created.
type SocietyAccountIndex interface {
	AddSocietyAccount(societyID, accountID [16]byte)
	InvalidateSocietyAccounts(societyID [16]byte)
}

// cachedAccountStore caches account metadata, which every payment reads 2-4
// times but which only changes on create and archive.
type cachedAccountStore struct {
	inner        AccountStore
	accounts     *cache.Map[[16]byte, db.Account]
	societyIndex SocietyAccountIndex
}

// NewCachedAccountStore wraps inner with an in-process write-through cache.
func NewCachedAccountStore(inner AccountStore, maxEntries int) AccountStore {
	return NewCachedAccountStoreWithSocietyIndex(inner, maxEntries, nil)
}

// NewCachedAccountStoreWithSocietyIndex wraps inner with a write-through
// account cache and keeps index in sync when society-owned accounts are
// created.
func NewCachedAccountStoreWithSocietyIndex(
	inner AccountStore,
	maxEntries int,
	index SocietyAccountIndex,
) AccountStore {
	return &cachedAccountStore{
		inner:        inner,
		accounts:     cache.New[[16]byte, db.Account](maxEntries),
		societyIndex: index,
	}
}

func (s *cachedAccountStore) CreateAccount(ctx context.Context, arg db.CreateAccountParams) error {
	if err := s.inner.CreateAccount(ctx, arg); err != nil {
		// The insert may or may not have landed; let the next read decide.
		s.accounts.Delete(arg.ID.Bytes)
		if arg.SocietyID.Valid && s.societyIndex != nil {
			s.societyIndex.InvalidateSocietyAccounts(arg.SocietyID.Bytes)
		}
		return err
	}
	s.accounts.Set(arg.ID.Bytes, db.Account{
		ID:          arg.ID,
		AccountType: arg.AccountType,
		AccountName: arg.AccountName,
		OwnerType:   arg.OwnerType,
		OwnerID:     arg.OwnerID,
		SocietyID:   arg.SocietyID,
	})
	if arg.SocietyID.Valid && s.societyIndex != nil {
		s.societyIndex.AddSocietyAccount(arg.SocietyID.Bytes, arg.ID.Bytes)
	}
	return nil
}

// ReadAccount serves cached rows. Missing accounts (pgx.ErrNoRows) and other
// errors are never cached, so an account created later is seen immediately.
func (s *cachedAccountStore) ReadAccount(ctx context.Context, id pgtype.UUID) (db.Account, error) {
	if !id.Valid {
		return s.inner.ReadAccount(ctx, id)
	}
	return s.accounts.GetOrLoadContext(ctx, id.Bytes, func(loadCtx context.Context) (db.Account, error) {
		return s.inner.ReadAccount(loadCtx, id)
	})
}

func (s *cachedAccountStore) ArchiveAccount(ctx context.Context, id pgtype.UUID) error {
	if err := s.inner.ArchiveAccount(ctx, id); err != nil {
		s.accounts.Delete(id.Bytes)
		return err
	}
	s.accounts.Update(id.Bytes, func(a db.Account) db.Account {
		if !a.ArchivedAt.Valid {
			a.ArchivedAt = pgtype.Timestamptz{Time: time.Now(), Valid: true}
		}
		return a
	})
	return nil
}

// cachedSocietyStore caches society rows and society -> account ID listings,
// read on wallet creation and society routes and written only on create and
// archive.
type cachedSocietyStore struct {
	SocietyStore
	societies  *cache.Map[[16]byte, repository.Society]
	accountIDs *cache.Map[[16]byte, [][16]byte]
}

// NewCachedSocietyStore wraps inner with an in-process write-through cache.
// Audit writes and bank-detail purges pass straight through.
func NewCachedSocietyStore(inner SocietyStore, maxEntries int) SocietyStore {
	return &cachedSocietyStore{
		SocietyStore: inner,
		societies:    cache.New[[16]byte, repository.Society](maxEntries),
		accountIDs:   cache.New[[16]byte, [][16]byte](maxEntries),
	}
}

func (s *cachedSocietyStore) CreateSociety(
	ctx context.Context,
	soc repository.Society,
	audit repository.AuditEntry,
) error {
	if err := s.SocietyStore.CreateSociety(ctx, soc, audit); err != nil {
		return err
	}
	s.societies.Set(soc.ID, soc)
	s.accountIDs.Set(soc.ID, nil)
	return nil
}

func (s *cachedSocietyStore) GetSociety(ctx context.Context, id [16]byte) (repository.Society, error) {
	return s.societies.GetOrLoadContext(ctx, id, func(loadCtx context.Context) (repository.Society, error) {
		return s.SocietyStore.GetSociety(loadCtx, id)
	})
}

func (s *cachedSocietyStore) ListSocietyAccountIDs(ctx context.Context, id [16]byte) ([][16]byte, error) {
	return s.accountIDs.GetOrLoadContext(ctx, id, func(loadCtx context.Context) ([][16]byte, error) {
		return s.SocietyStore.ListSocietyAccountIDs(loadCtx, id)
	})
}

func (s *cachedSocietyStore) AddSocietyAccount(societyID, accountID [16]byte) {
	s.accountIDs.Update(societyID, func(ids [][16]byte) [][16]byte {
		for _, existing := range ids {
			if existing == accountID {
				return ids
			}
		}
		next := make([][16]byte, len(ids)+1)
		copy(next, ids)
		next[len(ids)] = accountID
		return next
	})
}

func (s *cachedSocietyStore) InvalidateSocietyAccounts(societyID [16]byte) {
	s.accountIDs.Delete(societyID)
}

func (s *cachedSocietyStore) ArchiveSociety(
	ctx context.Context,
	id [16]byte,
	audit repository.AuditEntry,
	purgeAudit repository.AuditEntry,
) (repository.Society, [][16]byte, error) {
	soc, purged, err := s.SocietyStore.ArchiveSociety(ctx, id, audit, purgeAudit)
	if err != nil {
		s.societies.Delete(id)
		return repository.Society{}, nil, err
	}
	s.societies.Set(id, soc)
	return soc, purged, nil
}

// WarmSystemAccounts loads the world account and both liquidity pools into
// the account cache, so the first payments do not pay for those reads, and
// reports any that are missing.
func (MMS MoneyModuleService) WarmSystemAccounts(ctx context.Context) error {
	system := []struct {
		name string
		id   [16]byte
	}{
		{"real ledger world account", constants.GetRealLedgerWorldBookId().Bytes()},
		{"real ledger liquidity pool", constants.GetRealLedgerLiquidityBookId().Bytes()},
		{"virtual ledger liquidity pool", constants.GetVirtualLedgerLiquidityBookId().Bytes()},
	}
	var errs []error
	for _, acc := range system {
		if _, err := MMS.queries().ReadAccount(ctx, pgtype.UUID{Bytes: acc.id, Valid: true}); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", acc.name, err))
		}
	}
	return errors.Join(errs...)
}

// cachedBankStore serves bank-details authorization (the account scope) from
// the shared account cache instead of a separate Postgres query. Account
// scope is ordinary metadata that payments already cache; it is not banking
// data, so caching it is safe.
//
// The encrypted bank_details row itself is deliberately NOT cached:
//   - every read must still write an audit row, so a row cache could not make
//     reads cheaper on their mandatory round trip; and
//   - ArchiveSociety purges bank_details in bulk SQL, which a service-level
//     row cache would not observe, so it could serve data that was erased for
//     privacy (APP 11.2).
type cachedBankStore struct {
	BankDetailsStore              // create/read/update/delete + audit pass through
	accounts         AccountStore // shared cached account store; serves scope
}

// NewCachedBankStore wraps inner so GetAccountScope is answered from the
// shared account cache. Pass the same AccountStore the payment path uses.
func NewCachedBankStore(inner BankDetailsStore, accounts AccountStore) BankDetailsStore {
	return &cachedBankStore{BankDetailsStore: inner, accounts: accounts}
}

func (s *cachedBankStore) GetAccountScope(
	ctx context.Context,
	id [16]byte,
) (repository.AccountScope, error) {
	acc, err := s.accounts.ReadAccount(ctx, pgtype.UUID{Bytes: id, Valid: true})
	if errors.Is(err, pgx.ErrNoRows) {
		return repository.AccountScope{}, repository.ErrNotFound
	}
	if err != nil {
		return repository.AccountScope{}, err
	}
	typ := string(db.AccountTypeREAL)
	if acc.AccountType.Valid && acc.AccountType.AccountType == db.AccountTypeVIRTUAL {
		typ = string(db.AccountTypeVIRTUAL)
	}
	return repository.AccountScope{
		ID:         id,
		Type:       typ,
		SocietyID:  acc.SocietyID.Bytes,
		HasSociety: acc.SocietyID.Valid,
		Archived:   acc.ArchivedAt.Valid,
	}, nil
}
