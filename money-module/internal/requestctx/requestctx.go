// Package requestctx carries the identity of the calling service through a
// request: who is acting (for the audit log) and which society the caller is
// scoped to (for tenant isolation).
//
// Callers identify themselves with gRPC metadata:
//
//	x-actor-id:   opaque caller identifier recorded in the audit log
//	x-society-id: UUID of the society the caller acts for; when present,
//	              every society-owned record outside that society is
//	              reported as not found
package requestctx

import (
	"context"
	"encoding/hex"
	"errors"
	"strings"
)

const (
	ActorHeader   = "x-actor-id"
	SocietyHeader = "x-society-id"

	// AnonymousActor is recorded when the caller sends no actor id.
	AnonymousActor = "anonymous"

	maxActorLen = 128
)

var (
	ErrInvalidActor = errors.New(
		ActorHeader + " must be 1-128 characters of [A-Za-z0-9._:@/-]",
	)
	ErrInvalidUUID = errors.New("value must be a UUID (8-4-4-4-12 hex)")
)

// Caller describes who is making the current request.
type Caller struct {
	Actor     string
	SocietyID [16]byte
	// Scoped is true when the caller declared a society; access is then
	// limited to that society's records.
	Scoped bool
}

// CanAccess reports whether the caller may see a record that belongs to
// recordSociety (hasSociety=false for records owned by no society).
//
// An unscoped caller (a trusted internal service) can see everything. A
// scoped caller can only see records owned by its own society.
func (c Caller) CanAccess(recordSociety [16]byte, hasSociety bool) bool {
	if !c.Scoped {
		return true
	}
	return hasSociety && recordSociety == c.SocietyID
}

type callerKey struct{}

// WithCaller returns a context that carries caller.
func WithCaller(ctx context.Context, caller Caller) context.Context {
	return context.WithValue(ctx, callerKey{}, caller)
}

// CallerFrom returns the caller stored in ctx, or an unscoped anonymous
// caller when none is set.
func CallerFrom(ctx context.Context) Caller {
	if caller, ok := ctx.Value(callerKey{}).(Caller); ok {
		return caller
	}
	return Caller{Actor: AnonymousActor}
}

// ParseActor validates an actor id. An empty value means anonymous.
func ParseActor(raw string) (string, error) {
	actor := strings.TrimSpace(raw)
	if actor == "" {
		return AnonymousActor, nil
	}
	if len(actor) > maxActorLen {
		return "", ErrInvalidActor
	}
	for _, r := range actor {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case strings.ContainsRune("._:@/-", r):
		default:
			return "", ErrInvalidActor
		}
	}
	return actor, nil
}

// ParseUUID parses the canonical textual UUID form.
func ParseUUID(raw string) ([16]byte, error) {
	var id [16]byte
	s := strings.TrimSpace(raw)
	if len(s) != 36 || s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
		return id, ErrInvalidUUID
	}
	compact := s[0:8] + s[9:13] + s[14:18] + s[19:23] + s[24:36]
	if _, err := hex.Decode(id[:], []byte(compact)); err != nil {
		return [16]byte{}, ErrInvalidUUID
	}
	return id, nil
}
