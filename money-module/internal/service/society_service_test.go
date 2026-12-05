package service

import (
	"bytes"
	"context"
	"errors"
	"sort"
	"sync"
	"testing"
	"time"

	"money-module/internal/repository"

	tb "github.com/tigerbeetle/tigerbeetle-go"
)

const societyTransfersResponseLimit = 1000

type perAccountTBClient struct {
	tb.Client
	mu        sync.Mutex
	byAccount map[tb.Uint128][]tb.Transfer
}

func (p *perAccountTBClient) CreateAccounts([]tb.Account) ([]tb.CreateAccountResult, error) {
	return nil, nil
}

func (p *perAccountTBClient) CreateTransfers([]tb.Transfer) ([]tb.CreateTransferResult, error) {
	return nil, nil
}

func (p *perAccountTBClient) GetAccountTransfers(
	filter tb.AccountFilter,
) ([]tb.Transfer, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]tb.Transfer(nil), p.byAccount[filter.AccountID]...), nil
}

func expectedSocietyTopTransfers(batches [][]tb.Transfer, limit int) []tb.Transfer {
	seen := make(map[tb.Uint128]struct{})
	var all []tb.Transfer
	for _, batch := range batches {
		for _, tr := range batch {
			if _, dup := seen[tr.ID]; dup {
				continue
			}
			seen[tr.ID] = struct{}{}
			all = append(all, tr)
		}
	}
	sort.Slice(all, func(i, j int) bool {
		if all[i].Timestamp != all[j].Timestamp {
			return all[i].Timestamp > all[j].Timestamp
		}
		bi, bj := all[i].ID.Bytes(), all[j].ID.Bytes()
		return bytes.Compare(bi[:], bj[:]) > 0
	})
	if len(all) > limit {
		all = all[:limit]
	}
	return all
}

type fakeSocietyStore struct {
	societies map[[16]byte]repository.Society
	accounts  map[[16]byte][][16]byte
	purged    map[[16]byte][][16]byte
	audits    []repository.AuditEntry
}

func newFakeSocietyStore() *fakeSocietyStore {
	return &fakeSocietyStore{
		societies: make(map[[16]byte]repository.Society),
		accounts:  make(map[[16]byte][][16]byte),
		purged:    make(map[[16]byte][][16]byte),
	}
}

func (f *fakeSocietyStore) RecordAudit(_ context.Context, e repository.AuditEntry) error {
	f.audits = append(f.audits, e)
	return nil
}

func (f *fakeSocietyStore) CreateSociety(_ context.Context, soc repository.Society, a repository.AuditEntry) error {
	if _, ok := f.societies[soc.ID]; ok {
		return repository.ErrAlreadyExists
	}
	f.societies[soc.ID] = soc
	f.audits = append(f.audits, a)
	return nil
}

func (f *fakeSocietyStore) GetSociety(_ context.Context, id [16]byte) (repository.Society, error) {
	soc, ok := f.societies[id]
	if !ok {
		return repository.Society{}, repository.ErrNotFound
	}
	return soc, nil
}

func (f *fakeSocietyStore) ArchiveSociety(
	_ context.Context,
	id [16]byte,
	a, purgeAudit repository.AuditEntry,
) (repository.Society, [][16]byte, error) {
	soc, ok := f.societies[id]
	if !ok {
		return repository.Society{}, nil, repository.ErrNotFound
	}
	soc.Archived = true
	f.societies[id] = soc
	purged := f.accounts[id]
	for _, accountID := range purged {
		e := purgeAudit
		e.ResourceID = accountID
		f.audits = append(f.audits, e)
	}
	f.purged[id] = purged
	f.audits = append(f.audits, a)
	return soc, purged, nil
}

func (f *fakeSocietyStore) ListSocietyAccountIDs(_ context.Context, id [16]byte) ([][16]byte, error) {
	return f.accounts[id], nil
}

func TestSocietyCreateRead(t *testing.T) {
	store := newFakeSocietyStore()
	id := testUUID(0x50)
	svc := &SocietyService{Store: store, NewID: fixedID(id)}
	ctx := context.Background()

	soc, err := svc.Create(ctx, "  UNSW   DevSoc ")
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if soc.ID != id || soc.Name != "UNSW DevSoc" {
		t.Fatalf("unexpected society: %+v", soc)
	}
	if a := store.audits[0]; a.Action != actionSocietyCreate || a.ResourceID != id {
		t.Fatalf("create not audited: %+v", a)
	}

	got, err := svc.Read(scopedCtx(id), id)
	if err != nil || got.Name != "UNSW DevSoc" {
		t.Fatalf("Read: %+v, %v", got, err)
	}
	if _, err := svc.Read(scopedCtx(testUUID(0x51)), id); !errors.Is(err, ErrSocietyNotFound) {
		t.Fatalf("other society must look like not found, got %v", err)
	}
	if _, err := svc.Read(ctx, testUUID(0x52)); !errors.Is(err, ErrSocietyNotFound) {
		t.Fatalf("expected ErrSocietyNotFound, got %v", err)
	}

	for _, bad := range []string{"", "   ", "bad\x00name"} {
		if _, err := svc.Create(ctx, bad); !errors.Is(err, ErrInvalidSocietyName) {
			t.Errorf("Create(%q): expected ErrInvalidSocietyName, got %v", bad, err)
		}
	}
}

func TestSocietyArchivePurgesBankDetails(t *testing.T) {
	store := newFakeSocietyStore()
	id := testUUID(0x50)
	store.societies[id] = repository.Society{ID: id, Name: "DevSoc"}
	store.accounts[id] = [][16]byte{testUUID(1), testUUID(2)}
	svc := &SocietyService{Store: store}

	soc, err := svc.Archive(scopedCtx(id), id)
	if err != nil || !soc.Archived {
		t.Fatalf("Archive: %+v, %v", soc, err)
	}
	purges := 0
	for _, a := range store.audits {
		if a.Action == actionBankPurge {
			purges++
		}
	}
	if purges != 2 {
		t.Fatalf("expected 2 purge audit entries, got %d", purges)
	}

	if _, err := svc.Archive(scopedCtx(testUUID(0x51)), id); !errors.Is(err, ErrSocietyNotFound) {
		t.Fatalf("foreign archive: expected ErrSocietyNotFound, got %v", err)
	}
}

func TestSocietyTransfers(t *testing.T) {
	store := newFakeSocietyStore()
	id := testUUID(0x50)
	store.societies[id] = repository.Society{ID: id}
	store.accounts[id] = [][16]byte{testUUID(1), testUUID(2)}

	older := tb.Transfer{ID: tb.ToUint128(1), Timestamp: 10}
	newer := tb.Transfer{ID: tb.ToUint128(2), Timestamp: 20}
	tbClient := &fakeTBClient{accountTransfersRes: []tb.Transfer{older, newer}}
	svc := &SocietyService{Store: store, Tb: tbClient}

	got, err := svc.Transfers(scopedCtx(id), id)
	if err != nil {
		t.Fatalf("Transfers: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("expected 2 deduplicated transfers, got %d", len(got))
	}
	if got[0].ID != newer.ID {
		t.Fatalf("expected newest first")
	}
	flags := tb.AccountFilterFlags{Debits: true, Credits: true, Reversed: true}.ToUint32()
	if tbClient.lastAccountFilter.Flags != flags {
		t.Fatalf("unexpected filter flags %d", tbClient.lastAccountFilter.Flags)
	}

	queried := map[tb.Uint128]bool{}
	for _, f := range tbClient.accountFilters {
		queried[f.AccountID] = true
	}
	if len(queried) != 2 || !queried[tb.BytesToUint128(testUUID(1))] || !queried[tb.BytesToUint128(testUUID(2))] {
		t.Fatalf("expected one lookup per society account, got %d", len(tbClient.accountFilters))
	}

	failing := &SocietyService{Store: store, Tb: &fakeTBClient{accountTransfersErr: errors.New("tb down")}}
	if _, err := failing.Transfers(context.Background(), id); err == nil {
		t.Fatal("a failed lookup must fail the request")
	}

	if _, err := svc.Transfers(scopedCtx(testUUID(0x51)), id); !errors.Is(err, ErrSocietyNotFound) {
		t.Fatalf("foreign transfers: expected ErrSocietyNotFound, got %v", err)
	}
	if _, err := svc.Transfers(context.Background(), testUUID(0x52)); !errors.Is(err, ErrSocietyNotFound) {
		t.Fatalf("unknown society: expected ErrSocietyNotFound, got %v", err)
	}

	svc.RequireSocietyScope = true
	if _, err := svc.Transfers(context.Background(), id); !errors.Is(err, ErrSocietyScopeRequired) {
		t.Fatalf("expected ErrSocietyScopeRequired, got %v", err)
	}
}

func TestSocietyTransfers_TopKDeduplicationAndOrdering(t *testing.T) {
	const (
		accountCount    = 20
		perAccountCount = 200
	)
	store := newFakeSocietyStore()
	societyID := testUUID(0x50)
	store.societies[societyID] = repository.Society{ID: societyID}

	tbClient := &perAccountTBClient{byAccount: make(map[tb.Uint128][]tb.Transfer)}
	var batches [][]tb.Transfer

	for a := 0; a < accountCount; a++ {
		accountID := testUUID(byte(a + 1))
		store.accounts[societyID] = append(store.accounts[societyID], accountID)

		batch := make([]tb.Transfer, perAccountCount)
		for i := 0; i < perAccountCount; i++ {
			ts := uint64(a*perAccountCount + i)
			if i%17 == 0 {
				ts = 50_000
			}
			batch[i] = tb.Transfer{
				ID:        tb.ToUint128(uint64(a*perAccountCount+i) + 1),
				Timestamp: ts,
			}
		}
		if a == 1 {
			batch = append([]tb.Transfer{batches[0][0]}, batch...)
		}
		tbClient.byAccount[tb.BytesToUint128(accountID)] = batch
		batches = append(batches, batch)
	}

	svc := &SocietyService{Store: store, Tb: tbClient}
	got, err := svc.Transfers(scopedCtx(societyID), societyID)
	if err != nil {
		t.Fatalf("Transfers: %v", err)
	}
	if len(got) != societyTransfersResponseLimit {
		t.Fatalf("len = %d, want %d", len(got), societyTransfersResponseLimit)
	}

	seen := make(map[tb.Uint128]struct{}, len(got))
	for i, tr := range got {
		if _, dup := seen[tr.ID]; dup {
			t.Fatalf("duplicate transfer id at %d", i)
		}
		seen[tr.ID] = struct{}{}
		if i > 0 {
			prev := got[i-1]
			if tr.Timestamp > prev.Timestamp {
				t.Fatalf("not sorted newest-first at %d", i)
			}
			if tr.Timestamp == prev.Timestamp {
				ti, pi := tr.ID.Bytes(), prev.ID.Bytes()
				if bytes.Compare(ti[:], pi[:]) >= 0 {
					t.Fatalf("tie-break at %d: expected higher ID first", i)
				}
			}
		}
	}

	want := expectedSocietyTopTransfers(batches, societyTransfersResponseLimit)
	if len(want) != len(got) {
		t.Fatalf("expected helper len %d != got %d", len(want), len(got))
	}
	for i := range want {
		if got[i].ID != want[i].ID || got[i].Timestamp != want[i].Timestamp {
			t.Fatalf("position %d: got (%v,%d) want (%v,%d)",
				i, got[i].ID, got[i].Timestamp, want[i].ID, want[i].Timestamp)
		}
	}
}

var errGatedLookup = errors.New("gated lookup failed")

// gatedLookupTBClient blocks every GetAccountTransfers call on gate. When
// failTrigger is set, the first call instead waits on failTrigger and then
// fails.
type gatedLookupTBClient struct {
	tb.Client
	gate        chan struct{}
	failTrigger chan struct{}
	entered     chan struct{}

	mu      sync.Mutex
	queried []tb.Uint128
}

func (g *gatedLookupTBClient) GetAccountTransfers(filter tb.AccountFilter) ([]tb.Transfer, error) {
	g.mu.Lock()
	g.queried = append(g.queried, filter.AccountID)
	n := len(g.queried)
	g.mu.Unlock()
	g.entered <- struct{}{}

	if n == 1 && g.failTrigger != nil {
		<-g.failTrigger
		return nil, errGatedLookup
	}
	<-g.gate
	return nil, nil
}

func (g *gatedLookupTBClient) queriedAccounts() []tb.Uint128 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]tb.Uint128(nil), g.queried...)
}

func TestSocietyTransfers_StopsDispatchingOnErrorOrCancel(t *testing.T) {
	const accountCount = maxConcurrentAccountLookups + 8

	run := func(t *testing.T, failLookup bool) {
		store := newFakeSocietyStore()
		societyID := testUUID(0x50)
		store.societies[societyID] = repository.Society{ID: societyID}
		for a := 0; a < accountCount; a++ {
			store.accounts[societyID] = append(store.accounts[societyID], testUUID(byte(a+1)))
		}

		tbClient := &gatedLookupTBClient{
			gate:    make(chan struct{}),
			entered: make(chan struct{}, accountCount),
		}
		if failLookup {
			tbClient.failTrigger = make(chan struct{})
		}
		var gateOnce sync.Once
		openGate := func() { gateOnce.Do(func() { close(tbClient.gate) }) }
		t.Cleanup(openGate)

		ctx, cancel := context.WithCancel(scopedCtx(societyID))
		defer cancel()
		svc := &SocietyService{Store: store, Tb: tbClient}
		done := make(chan error, 1)
		go func() {
			_, err := svc.Transfers(ctx, societyID)
			done <- err
		}()

		for i := 0; i < maxConcurrentAccountLookups; i++ {
			select {
			case <-tbClient.entered:
			case <-time.After(2 * time.Second):
				t.Fatalf("only %d of %d lookups started", i, maxConcurrentAccountLookups)
			}
		}
		// Let the dispatcher park on the full in-flight channel.
		time.Sleep(20 * time.Millisecond)
		if n := len(tbClient.queriedAccounts()); n != maxConcurrentAccountLookups {
			t.Fatalf("lookups started = %d, want %d while in-flight is full", n, maxConcurrentAccountLookups)
		}

		if failLookup {
			// The failing lookup frees a slot right after canceling.
			close(tbClient.failTrigger)
		} else {
			cancel()
		}
		time.Sleep(50 * time.Millisecond)
		if n := len(tbClient.queriedAccounts()); n != maxConcurrentAccountLookups {
			t.Fatalf("lookups started after stop = %d, want %d", n, maxConcurrentAccountLookups)
		}

		openGate()
		var err error
		select {
		case err = <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("Transfers did not return after releasing lookups")
		}
		wantErr := context.Canceled
		if failLookup {
			wantErr = errGatedLookup
		}
		if !errors.Is(err, wantErr) {
			t.Fatalf("Transfers error = %v, want %v", err, wantErr)
		}

		queried := tbClient.queriedAccounts()
		if len(queried) != maxConcurrentAccountLookups {
			t.Fatalf("total lookups = %d, want %d", len(queried), maxConcurrentAccountLookups)
		}
		undispatched := make(map[tb.Uint128]bool)
		for _, id := range store.accounts[societyID][maxConcurrentAccountLookups:] {
			undispatched[tb.BytesToUint128(id)] = true
		}
		for _, id := range queried {
			if undispatched[id] {
				t.Fatalf("account %v beyond the first %d was dispatched", id, maxConcurrentAccountLookups)
			}
		}
	}

	t.Run("lookup error", func(t *testing.T) { run(t, true) })
	t.Run("context canceled", func(t *testing.T) { run(t, false) })
}

func BenchmarkSocietyTransfers_ManyAccounts(b *testing.B) {
	const (
		accountCount    = 50
		perAccountCount = 1000
	)
	store := newFakeSocietyStore()
	societyID := testUUID(0x50)
	store.societies[societyID] = repository.Society{ID: societyID}
	tbClient := &perAccountTBClient{byAccount: make(map[tb.Uint128][]tb.Transfer)}

	for a := 0; a < accountCount; a++ {
		accountID := testUUID(byte(a + 1))
		store.accounts[societyID] = append(store.accounts[societyID], accountID)
		batch := make([]tb.Transfer, perAccountCount)
		for i := range batch {
			batch[i] = tb.Transfer{
				ID:        tb.ToUint128(uint64(a*perAccountCount + i + 1)),
				Timestamp: uint64(a*perAccountCount + i),
			}
		}
		tbClient.byAccount[tb.BytesToUint128(accountID)] = batch
	}

	svc := &SocietyService{Store: store, Tb: tbClient}
	ctx := scopedCtx(societyID)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := svc.Transfers(ctx, societyID); err != nil {
			b.Fatal(err)
		}
	}
}
