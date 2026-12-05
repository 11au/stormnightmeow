package service

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"unicode"
	"unicode/utf8"

	"money-module/internal/repository"
	"money-module/internal/requestctx"

	tb "github.com/tigerbeetle/tigerbeetle-go"
)

const (
	maxSocietyNameRunes = 200
	// societyTransfersLimit caps one GetSocietyTransfers response; the
	// newest transfers are returned first.
	societyTransfersLimit = 1000
	// maxConcurrentAccountLookups bounds goroutines per request; the client
	// batches whatever is in flight together.
	maxConcurrentAccountLookups = 64
)

// SocietyStore is the persistence the society service needs.
type SocietyStore interface {
	auditRecorder
	CreateSociety(ctx context.Context, soc repository.Society, audit repository.AuditEntry) error
	GetSociety(ctx context.Context, id [16]byte) (repository.Society, error)
	ArchiveSociety(
		ctx context.Context,
		id [16]byte,
		audit repository.AuditEntry,
		purgeAudit repository.AuditEntry,
	) (repository.Society, [][16]byte, error)
	ListSocietyAccountIDs(ctx context.Context, id [16]byte) ([][16]byte, error)
}

// SocietyService manages societies, the tenancy boundary of the module.
type SocietyService struct {
	Store SocietyStore
	Tb    tb.Client
	// RequireSocietyScope rejects callers that do not send x-society-id on
	// society-scoped routes (read, archive, transfers).
	RequireSocietyScope bool
	// NewID is overridable in tests.
	NewID func() [16]byte
}

func (s *SocietyService) newID() [16]byte {
	if s.NewID != nil {
		return s.NewID()
	}
	return tb.ID().Bytes()
}

// Create registers a new society.
func (s *SocietyService) Create(ctx context.Context, name string) (repository.Society, error) {
	caller := requestctx.CallerFrom(ctx)
	clean, err := normalizeDisplayName(name, ErrInvalidSocietyName)
	if err != nil {
		return repository.Society{}, err
	}
	soc := repository.Society{ID: s.newID(), Name: clean}
	audit := newAuditEntry(caller, actionSocietyCreate, resourceSociety,
		soc.ID, soc.ID, true, repository.OutcomeSuccess)
	if err := s.Store.CreateSociety(ctx, soc, audit); err != nil {
		return repository.Society{}, err
	}
	return soc, nil
}

// Read returns a society the caller is allowed to see.
func (s *SocietyService) Read(ctx context.Context, id [16]byte) (repository.Society, error) {
	if err := s.authorize(ctx, id); err != nil {
		return repository.Society{}, err
	}
	soc, err := s.Store.GetSociety(ctx, id)
	if errors.Is(err, repository.ErrNotFound) {
		return repository.Society{}, ErrSocietyNotFound
	}
	return soc, err
}

// Archive archives the society and permanently erases the bank details of
// all its accounts (APP 11.2). Ledger history is kept.
func (s *SocietyService) Archive(ctx context.Context, id [16]byte) (repository.Society, error) {
	caller := requestctx.CallerFrom(ctx)
	if err := s.authorize(ctx, id); err != nil {
		recordOutcome(ctx, s.Store, newAuditEntry(caller, actionSocietyArchive,
			resourceSociety, id, id, true, repository.OutcomeDenied))
		return repository.Society{}, err
	}
	audit := newAuditEntry(caller, actionSocietyArchive, resourceSociety,
		id, id, true, repository.OutcomeSuccess)
	purgeAudit := newAuditEntry(caller, actionBankPurge, resourceBankDetails,
		[16]byte{}, id, true, repository.OutcomeSuccess)

	soc, _, err := s.Store.ArchiveSociety(ctx, id, audit, purgeAudit)
	if errors.Is(err, repository.ErrNotFound) {
		return repository.Society{}, ErrSocietyNotFound
	}
	return soc, err
}

// Transfers returns the newest transfers that touch any account of the
// society, deduplicated (a transfer between two of its own accounts appears
// once). Only this society's accounts are queried, so nothing from other
// societies is disclosed beyond the counterparty account id.
func (s *SocietyService) Transfers(ctx context.Context, id [16]byte) ([]tb.Transfer, error) {
	caller := requestctx.CallerFrom(ctx)
	if err := s.authorize(ctx, id); err != nil {
		recordOutcome(ctx, s.Store, newAuditEntry(caller, actionSocietyTransfers,
			resourceSociety, id, id, true, repository.OutcomeDenied))
		return nil, err
	}
	if _, err := s.Store.GetSociety(ctx, id); err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, ErrSocietyNotFound
		}
		return nil, err
	}

	accountIDs, err := s.Store.ListSocietyAccountIDs(ctx, id)
	if err != nil {
		return nil, err
	}

	batches, err := s.fetchAccountTransfers(ctx, accountIDs)
	if err != nil {
		return nil, err
	}
	transfers := mergeNewest(batches)

	recordOutcome(ctx, s.Store, newAuditEntry(caller, actionSocietyTransfers,
		resourceSociety, id, id, true, repository.OutcomeSuccess))
	return transfers, nil
}

// mergeNewest merges per-account transfer batches into the newest
// societyTransfersLimit transfers overall, deduplicating by id (a transfer
// between two accounts of the same society appears once). It keeps at most
// societyTransfersLimit transfer structs in memory regardless of how many
// accounts the society has, so a large society cannot exhaust RAM.
func mergeNewest(batches [][]tb.Transfer) []tb.Transfer {
	seen := make(map[tb.Uint128]struct{})
	h := make(transferMinHeap, 0, societyTransfersLimit)
	for _, batch := range batches {
		for _, t := range batch {
			if _, dup := seen[t.ID]; dup {
				continue
			}
			seen[t.ID] = struct{}{}
			switch {
			case h.Len() < societyTransfersLimit:
				heap.Push(&h, t)
			case t.Timestamp > h[0].Timestamp:
				// Heap is full and t is newer than the oldest kept: replace.
				h[0] = t
				heap.Fix(&h, 0)
			}
		}
	}
	// Drain the min-heap into newest-first order.
	out := make([]tb.Transfer, h.Len())
	for i := len(out) - 1; i >= 0; i-- {
		out[i] = heap.Pop(&h).(tb.Transfer)
	}
	return out
}

// transferMinHeap is a min-heap on Timestamp: its root is the oldest kept
// transfer, the first to be evicted once the heap is full.
type transferMinHeap []tb.Transfer

func (h transferMinHeap) Len() int           { return len(h) }
func (h transferMinHeap) Less(i, j int) bool { return h[i].Timestamp < h[j].Timestamp }
func (h transferMinHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }

func (h *transferMinHeap) Push(x any) { *h = append(*h, x.(tb.Transfer)) }

func (h *transferMinHeap) Pop() any {
	old := *h
	n := len(old)
	x := old[n-1]
	*h = old[:n-1]
	return x
}

// fetchAccountTransfers queries every account concurrently. The shared
// TigerBeetle client merges concurrent calls into a single request
// (multi-batching), so a society with many accounts costs roughly one round
// trip instead of one per account. Results keep the order of accountIDs.
func (s *SocietyService) fetchAccountTransfers(
	ctx context.Context,
	accountIDs [][16]byte,
) ([][]tb.Transfer, error) {
	results := make([][]tb.Transfer, len(accountIDs))
	errs := make([]error, len(accountIDs))
	inFlight := make(chan struct{}, maxConcurrentAccountLookups)
	var wg sync.WaitGroup

	for i, accountID := range accountIDs {
		if err := ctx.Err(); err != nil {
			wg.Wait()
			return nil, err
		}
		inFlight <- struct{}{}
		wg.Add(1)
		go func(i int, accountID [16]byte) {
			defer func() {
				<-inFlight
				wg.Done()
			}()
			results[i], errs[i] = s.Tb.GetAccountTransfers(tb.AccountFilter{
				AccountID: tb.BytesToUint128(accountID),
				Limit:     societyTransfersLimit,
				Flags: tb.AccountFilterFlags{
					Debits:   true,
					Credits:  true,
					Reversed: true,
				}.ToUint32(),
			})
		}(i, accountID)
	}
	wg.Wait()

	if err := errors.Join(errs...); err != nil {
		return nil, fmt.Errorf("fetch society transfers: %w", err)
	}
	return results, nil
}

// authorize checks a scoped caller is acting on its own society. Other
// societies are reported as not found.
func (s *SocietyService) authorize(ctx context.Context, id [16]byte) error {
	caller := requestctx.CallerFrom(ctx)
	if s.RequireSocietyScope && !caller.Scoped {
		return ErrSocietyScopeRequired
	}
	if !caller.CanAccess(id, true) {
		return ErrSocietyNotFound
	}
	return nil
}

// normalizeDisplayName trims and collapses whitespace and rejects control
// characters.
func normalizeDisplayName(raw string, invalid error) (string, error) {
	name := strings.Join(strings.Fields(raw), " ")
	if name == "" || !utf8.ValidString(name) ||
		utf8.RuneCountInString(name) > maxSocietyNameRunes {
		return "", invalid
	}
	for _, r := range name {
		if !unicode.IsPrint(r) {
			return "", invalid
		}
	}
	return name, nil
}
