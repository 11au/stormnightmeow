package grpc

import (
	"bytes"
	"testing"

	tb "github.com/tigerbeetle/tigerbeetle-go"
)

const benchTransferCount = 8189

func makeBenchTransfers(n int) []tb.Transfer {
	out := make([]tb.Transfer, n)
	for i := range out {
		id := [16]byte{0xaa, byte(i >> 8), byte(i), 0x01}
		debit := [16]byte{0xbb, byte(i >> 8), byte(i), 0x02}
		credit := [16]byte{0xcc, byte(i >> 8), byte(i), 0x03}
		out[i] = tb.Transfer{
			ID:              tb.BytesToUint128(id),
			DebitAccountID:  tb.BytesToUint128(debit),
			CreditAccountID: tb.BytesToUint128(credit),
		}
	}
	return out
}

func TestToProtoTransfers_CorrectnessAndAllocs(t *testing.T) {
	t.Run("empty", func(t *testing.T) {
		got := toProtoTransfers(nil)
		if len(got) != 0 {
			t.Fatalf("expected empty slice, got %d", len(got))
		}
	})

	t.Run("multi correctness and slice independence", func(t *testing.T) {
		raw := []tb.Transfer{
			{
				ID:              tb.ToUint128(1),
				DebitAccountID:  tb.ToUint128(10),
				CreditAccountID: tb.ToUint128(20),
			},
			{
				ID:              tb.ToUint128(2),
				DebitAccountID:  tb.ToUint128(11),
				CreditAccountID: tb.ToUint128(21),
			},
		}
		got := toProtoTransfers(raw)
		if len(got) != 2 {
			t.Fatalf("len = %d", len(got))
		}
		for i, tr := range raw {
			id := tr.ID.Bytes()
			debit := tr.DebitAccountID.Bytes()
			credit := tr.CreditAccountID.Bytes()
			if !bytes.Equal(got[i].TransferId.Value, id[:]) {
				t.Fatalf("[%d] TransferId", i)
			}
			if !bytes.Equal(got[i].Sender.Value, debit[:]) {
				t.Fatalf("[%d] Sender", i)
			}
			if !bytes.Equal(got[i].Receiver.Value, credit[:]) {
				t.Fatalf("[%d] Receiver", i)
			}
		}
		got[0].TransferId.Value[0] = 0xff
		got[0].Sender.Value[0] = 0xff
		got[0].Receiver.Value[0] = 0xff
		if got[1].TransferId.Value[0] == 0xff ||
			got[1].Sender.Value[0] == 0xff ||
			got[1].Receiver.Value[0] == 0xff {
			t.Fatal("proto UUID byte slices must be independent")
		}
	})

	t.Run("large alloc budget", func(t *testing.T) {
		raw := makeBenchTransfers(benchTransferCount)
		allocs := testing.AllocsPerRun(5, func() {
			_ = toProtoTransfers(raw)
		})
		if allocs > 10 {
			t.Fatalf("toProtoTransfers(%d) allocs = %.1f, want <= 10", benchTransferCount, allocs)
		}
	})
}

func BenchmarkToProtoTransfers(b *testing.B) {
	raw := makeBenchTransfers(benchTransferCount)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = toProtoTransfers(raw)
	}
}
