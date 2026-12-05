package logging

import (
	"bytes"
	"errors"
	"log/slog"
	"strings"
	"testing"
)

func TestRedactText(t *testing.T) {
	cases := map[string]string{
		"bsb 062-000 rejected":                                  "bsb [REDACTED] rejected",
		"acct 12345678 failed":                                  "acct [REDACTED] failed",
		"card 4111 1111 1111 1111":                              "card [REDACTED]",
		"amount 500 ok":                                         "amount 500 ok",
		"key=q83vEjRWeJAkU3iQ0d2l1Nn1b3Q8Pn5jH6Wm2x3y4z0=":      "key=[REDACTED]",
		"account 11223344-5566-4788-89aa-bbccddeeff01 archived": "account 11223344-5566-4788-89aa-bbccddeeff01 archived",
	}
	for in, want := range cases {
		if got := RedactText(in); got != want {
			t.Errorf("RedactText(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestIsSensitiveKey(t *testing.T) {
	for _, k := range []string{
		"bsb", "BSB", "account_number", "accountNumber", "account-holder-name",
		"MM_BANK_ENCRYPTION_KEY", "key", "api_key", "password", "pan", "cvv",
	} {
		if !IsSensitiveKey(k) {
			t.Errorf("IsSensitiveKey(%q) = false", k)
		}
	}
	for _, k := range []string{"method", "code", "account_id", "company", "society_id", "actor"} {
		if IsSensitiveKey(k) {
			t.Errorf("IsSensitiveKey(%q) = true", k)
		}
	}
}

type opaque struct{ BSB, Account string }

func TestHandlerRedactsEverywhere(t *testing.T) {
	var buf bytes.Buffer
	log := New(&buf, slog.LevelDebug)

	log.Info("saving 062-000 / 12345678",
		"bsb", "062000",
		"account_number", "12345678",
		"err", errors.New("duplicate key 98765432"),
		"payload", opaque{"062000", "12345678"},
		"account_id", "11223344-5566-4788-89aa-bbccddeeff01",
		"count", 3,
	)

	out := buf.String()
	for _, leaked := range []string{"062000", "062-000", "12345678", "98765432"} {
		if strings.Contains(out, leaked) {
			t.Fatalf("log line leaks %q: %s", leaked, out)
		}
	}
	for _, kept := range []string{"11223344-5566-4788-89aa-bbccddeeff01", `"count":3`} {
		if !strings.Contains(out, kept) {
			t.Fatalf("log line lost %q: %s", kept, out)
		}
	}
}
