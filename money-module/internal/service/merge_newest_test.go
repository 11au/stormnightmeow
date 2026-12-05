package service

import (
	"testing"

	tb "github.com/tigerbeetle/tigerbeetle-go"
)

func tf(id uint64, ts uint64) tb.Transfer {
	return tb.Transfer{ID: tb.ToUint128(id), Timestamp: ts}
}

func TestMergeNewestKeepsNewestAndDedupes(t *testing.T) {
	// Two accounts; a shared transfer (id 2) appears in both batches.
	batches := [][]tb.Transfer{
		{tf(3, 30), tf(2, 20)},
		{tf(2, 20), tf(1, 10)},
	}
	got := mergeNewest(batches)
	if len(got) != 3 {
		t.Fatalf("expected 3 unique transfers, got %d", len(got))
	}
	// Newest first.
	if got[0].Timestamp != 30 || got[1].Timestamp != 20 || got[2].Timestamp != 10 {
		t.Fatalf("not sorted newest-first: %+v", got)
	}
}

func TestMergeNewestBoundsMemory(t *testing.T) {
	// Far more transfers than the cap, across many accounts: the result is
	// capped and holds the globally newest ones.
	var batches [][]tb.Transfer
	id := uint64(0)
	for acc := 0; acc < 10; acc++ {
		var batch []tb.Transfer
		for i := 0; i < societyTransfersLimit; i++ {
			id++
			batch = append(batch, tf(id, id)) // timestamp == id, strictly increasing
		}
		batches = append(batches, batch)
	}
	got := mergeNewest(batches)
	if len(got) != societyTransfersLimit {
		t.Fatalf("expected cap %d, got %d", societyTransfersLimit, len(got))
	}
	// The newest timestamp overall is the last id assigned.
	if got[0].Timestamp != id {
		t.Fatalf("newest = %d, want %d", got[0].Timestamp, id)
	}
	// And the oldest kept is exactly cap-th from the top.
	if got[len(got)-1].Timestamp != id-uint64(societyTransfersLimit)+1 {
		t.Fatalf("oldest kept = %d, want %d", got[len(got)-1].Timestamp, id-uint64(societyTransfersLimit)+1)
	}
}
