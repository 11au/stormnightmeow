package service

import (
	"bytes"
	"container/heap"
	"context"
	"errors"
	"fmt"
	"sort"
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
	maxConcurrentAccountLookups = 16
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

func transferGreater(a, b tb.Transfer) bool {
	if a.Timestamp != b.Timestamp {
		return a.Timestamp > b.Timestamp
	}
	aBytes, bBytes := a.ID.Bytes(), b.ID.Bytes()
	return bytes.Compare(aBytes[:], bBytes[:]) > 0
}

type transferHeap []tb.Transfer

func (h transferHeap) Len() int { return len(h) }

func (h transferHeap) Less(i, j int) bool {
	return transferGreater(h[j], h[i])
}

func (h transferHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

func (h *transferHeap) Push(x any) {
	*h = append(*h, x.(tb.Transfer))
}

func (h *transferHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

type topKTransfers struct {
	mu    sync.Mutex
	heap  transferHeap
	seen  map[tb.Uint128]struct{}
	limit int
}

func newTopKTransfers(limit int) *topKTransfers {
	return &topKTransfers{
		heap:  make(transferHeap, 0, limit),
		seen:  make(map[tb.Uint128]struct{}, limit),
		limit: limit,
	}
}

func (c *topKTransfers) add(t tb.Transfer) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if len(c.heap) == c.limit && !transferGreater(t, c.heap[0]) {
		return
	}
	if _, dup := c.seen[t.ID]; dup {
		return
	}
	if len(c.heap) < c.limit {
		heap.Push(&c.heap, t)
		c.seen[t.ID] = struct{}{}
		return
	}
	delete(c.seen, c.heap[0].ID)
	c.heap[0] = t
	heap.Fix(&c.heap, 0)
	c.seen[t.ID] = struct{}{}
}

func (c *topKTransfers) sortedDescending() []tb.Transfer {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := append([]tb.Transfer(nil), c.heap...)
	sort.Slice(out, func(i, j int) bool {
		return transferGreater(out[i], out[j])
	})
	return out
}

// mergeNewest merges per-account transfer batches into the newest
// societyTransfersLimit transfers overall, deduplicating by id.
func mergeNewest(batches [][]tb.Transfer) []tb.Transfer {
	collector := newTopKTransfers(societyTransfersLimit)
	for _, batch := range batches {
		for _, t := range batch {
			collector.add(t)
		}
	}
	return collector.sortedDescending()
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

	collector := newTopKTransfers(societyTransfersLimit)
	if err := s.fetchAccountTransfers(ctx, accountIDs, collector); err != nil {
		return nil, err
	}
	transfers := collector.sortedDescending()

	recordOutcome(ctx, s.Store, newAuditEntry(caller, actionSocietyTransfers,
		resourceSociety, id, id, true, repository.OutcomeSuccess))
	return transfers, nil
}

// fetchAccountTransfers queries every account concurrently. The shared
// TigerBeetle client merges concurrent calls into a single request
// (multi-batching), so a society with many accounts costs roughly one round
// trip instead of one per account. Results feed a bounded top-K collector.
func (s *SocietyService) fetchAccountTransfers(
	ctx context.Context,
	accountIDs [][16]byte,
	collector *topKTransfers,
) error {
	fetchCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	inFlight := make(chan struct{}, maxConcurrentAccountLookups)
	var wg sync.WaitGroup
	var firstErr error
	var errMu sync.Mutex

dispatch:
	for _, accountID := range accountIDs {
		if fetchCtx.Err() != nil {
			break
		}
		select {
		case inFlight <- struct{}{}:
		case <-fetchCtx.Done():
			break dispatch
		}
		if fetchCtx.Err() != nil {
			<-inFlight
			break
		}
		wg.Add(1)
		go func(accountID [16]byte) {
			defer func() {
				<-inFlight
				wg.Done()
			}()
			batch, err := s.Tb.GetAccountTransfers(tb.AccountFilter{
				AccountID: tb.BytesToUint128(accountID),
				Limit:     societyTransfersLimit,
				Flags: tb.AccountFilterFlags{
					Debits:   true,
					Credits:  true,
					Reversed: true,
				}.ToUint32(),
			})
			if err != nil {
				errMu.Lock()
				if firstErr == nil {
					firstErr = err
					cancel()
				}
				errMu.Unlock()
				return
			}
			for _, t := range batch {
				collector.add(t)
			}
		}(accountID)
	}
	wg.Wait()

	if firstErr != nil {
		return fmt.Errorf("fetch society transfers: %w", firstErr)
	}
	return fetchCtx.Err()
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
