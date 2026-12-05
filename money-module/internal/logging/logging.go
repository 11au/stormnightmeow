// Package logging provides structured JSON logging that redacts banking
// details and secrets before anything reaches stdout/stderr.
//
// Redaction is layered:
//  1. Attributes whose key names a sensitive field are replaced outright.
//  2. Every string value (including the log message and error values) is
//     scrubbed of digit runs shaped like BSBs, account or card numbers, and
//     of long base64/hex tokens shaped like keys.
//
// Callers should still never pass banking values to a logger; this package
// is the safety net, not the policy.
package logging

import (
	"io"
	"log/slog"
	"regexp"
	"strings"
)

// Redacted replaces any value removed from a log line.
const Redacted = "[REDACTED]"

var sensitiveKeyParts = []string{
	"bsb",
	"account_number",
	"accountnumber",
	"holder_name",
	"holdername",
	"encryption_key",
	"secret",
	"password",
	"passwd",
	"token",
	"authorization",
	"cookie",
	"cvv",
}

var (
	uuidPattern = regexp.MustCompile(
		`[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}`,
	)
	// 6+ digits, optionally split by single spaces or hyphens: BSBs
	// ("062-000"), account numbers, card numbers.
	digitRunPattern = regexp.MustCompile(`[0-9](?:[ -]?[0-9]){5,}`)
	// 32+ chars of base64/hex alphabet: encoded keys and tokens.
	tokenPattern = regexp.MustCompile(`[A-Za-z0-9+/_]{32,}={0,2}`)
)

// NewHandler returns a JSON slog handler that redacts sensitive data.
func NewHandler(w io.Writer, level slog.Leveler) slog.Handler {
	return slog.NewJSONHandler(w, &slog.HandlerOptions{
		Level:       level,
		ReplaceAttr: replaceAttr,
	})
}

// New returns a redacting JSON logger.
func New(w io.Writer, level slog.Leveler) *slog.Logger {
	return slog.New(NewHandler(w, level))
}

func replaceAttr(_ []string, a slog.Attr) slog.Attr {
	if IsSensitiveKey(a.Key) {
		return slog.String(a.Key, Redacted)
	}
	switch a.Value.Kind() {
	case slog.KindString:
		return slog.String(a.Key, RedactText(a.Value.String()))
	case slog.KindAny:
		if err, ok := a.Value.Any().(error); ok {
			return slog.String(a.Key, RedactText(err.Error()))
		}
		if s, ok := a.Value.Any().(interface{ String() string }); ok {
			return slog.String(a.Key, RedactText(s.String()))
		}
		// Unknown types could serialise anything; refuse to emit them.
		return slog.String(a.Key, Redacted)
	}
	return a
}

// IsSensitiveKey reports whether an attribute key names a field that must
// never be logged.
func IsSensitiveKey(key string) bool {
	k := strings.ToLower(strings.ReplaceAll(key, "-", "_"))
	if k == "key" || strings.HasSuffix(k, "_key") {
		return true
	}
	if k == "pan" { // exact only: "company", "span" etc. are fine
		return true
	}
	for _, part := range sensitiveKeyParts {
		if strings.Contains(k, part) {
			return true
		}
	}
	return false
}

// RedactText removes digit runs and key-like tokens from free text while
// keeping UUIDs (record identifiers) readable.
func RedactText(s string) string {
	if s == "" {
		return s
	}
	protected := uuidPattern.FindAllStringIndex(s, -1)
	var b strings.Builder
	last := 0
	for _, span := range protected {
		b.WriteString(redactSegment(s[last:span[0]]))
		b.WriteString(s[span[0]:span[1]])
		last = span[1]
	}
	b.WriteString(redactSegment(s[last:]))
	return b.String()
}

func redactSegment(s string) string {
	s = tokenPattern.ReplaceAllString(s, Redacted)
	return digitRunPattern.ReplaceAllString(s, Redacted)
}
