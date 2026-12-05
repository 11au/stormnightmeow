// Package fieldcrypt encrypts individual database columns at the application
// layer with AES-256-GCM, so sensitive values never reach Postgres in
// plaintext.
//
// Envelope layout (stored as BYTEA):
//
//	version (1 byte) || nonce (12 bytes) || ciphertext || GCM tag (16 bytes)
//
// Every ciphertext is bound to its row and column through the additional
// authenticated data (see ColumnAAD), so a value copied into another row or
// column fails authentication instead of decrypting.
package fieldcrypt

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strings"
)

// KeyEnvVar is the environment variable that holds the 32-byte key,
// encoded as base64 (standard or URL alphabet, padded or not) or hex.
const KeyEnvVar = "MM_BANK_ENCRYPTION_KEY"

const (
	keySize               = 32 // AES-256
	nonceSize             = 12 // GCM standard nonce
	tagSize               = 16 // GCM tag
	currentVersion   byte = 1
	minEnvelopeBytes      = 1 + nonceSize + tagSize
)

// Errors never include key material or plaintext.
var (
	ErrKeyMissing = errors.New("fieldcrypt: " + KeyEnvVar + " is not set")
	ErrKeyInvalid = errors.New(
		"fieldcrypt: encryption key must decode to 32 bytes (base64 or hex)",
	)
	ErrMalformed = errors.New("fieldcrypt: ciphertext is malformed")
	ErrDecrypt   = errors.New("fieldcrypt: ciphertext failed authentication")
)

// Cipher seals and opens column values. It is safe for concurrent use.
type Cipher struct {
	aead cipher.AEAD
}

// NewFromEnv builds a Cipher from KeyEnvVar.
func NewFromEnv() (*Cipher, error) {
	encoded, ok := os.LookupEnv(KeyEnvVar)
	if !ok || strings.TrimSpace(encoded) == "" {
		return nil, ErrKeyMissing
	}
	key, err := ParseKey(encoded)
	if err != nil {
		return nil, err
	}
	defer clear(key)
	return New(key)
}

// ParseKey decodes a 32-byte key from hex or base64. The returned slice
// should be cleared by the caller once it has been handed to New.
func ParseKey(encoded string) ([]byte, error) {
	s := strings.TrimSpace(encoded)
	if len(s) == hex.EncodedLen(keySize) {
		if key, err := hex.DecodeString(s); err == nil {
			return checkKey(key)
		}
	}
	decoders := []*base64.Encoding{
		base64.StdEncoding,
		base64.RawStdEncoding,
		base64.URLEncoding,
		base64.RawURLEncoding,
	}
	for _, enc := range decoders {
		key, err := enc.DecodeString(s)
		if err == nil && len(key) == keySize {
			return checkKey(key)
		}
		clear(key)
	}
	return nil, ErrKeyInvalid
}

func checkKey(key []byte) ([]byte, error) {
	if len(key) != keySize {
		clear(key)
		return nil, ErrKeyInvalid
	}
	// Reject a key made of one repeated byte (e.g. all zeros): almost
	// certainly a placeholder rather than a generated secret.
	uniform := true
	for _, b := range key[1:] {
		if b != key[0] {
			uniform = false
			break
		}
	}
	if uniform {
		clear(key)
		return nil, ErrKeyInvalid
	}
	return key, nil
}

// New builds a Cipher from a raw 32-byte key. The key is not retained; the
// caller may clear it after New returns.
func New(key []byte) (*Cipher, error) {
	if len(key) != keySize {
		return nil, ErrKeyInvalid
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("fieldcrypt: init AES: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("fieldcrypt: init GCM: %w", err)
	}
	return &Cipher{aead: aead}, nil
}

// Seal encrypts plaintext and binds it to aad.
func (c *Cipher) Seal(plaintext, aad []byte) ([]byte, error) {
	out := make([]byte, 1+nonceSize, minEnvelopeBytes+len(plaintext))
	out[0] = currentVersion
	nonce := out[1 : 1+nonceSize]
	if _, err := rand.Read(nonce); err != nil {
		return nil, fmt.Errorf("fieldcrypt: generate nonce: %w", err)
	}
	return c.aead.Seal(out, nonce, plaintext, versionedAAD(currentVersion, aad)), nil
}

// Open authenticates and decrypts an envelope produced by Seal with the same
// aad.
func (c *Cipher) Open(envelope, aad []byte) ([]byte, error) {
	if len(envelope) < minEnvelopeBytes {
		return nil, ErrMalformed
	}
	version := envelope[0]
	if version != currentVersion {
		return nil, ErrMalformed
	}
	nonce := envelope[1 : 1+nonceSize]
	sealed := envelope[1+nonceSize:]
	plaintext, err := c.aead.Open(nil, nonce, sealed, versionedAAD(version, aad))
	if err != nil {
		return nil, ErrDecrypt
	}
	return plaintext, nil
}

// SealString is Seal for string values.
func (c *Cipher) SealString(plaintext string, aad []byte) ([]byte, error) {
	return c.Seal([]byte(plaintext), aad)
}

// OpenString is Open for string values.
func (c *Cipher) OpenString(envelope, aad []byte) (string, error) {
	plaintext, err := c.Open(envelope, aad)
	if err != nil {
		return "", err
	}
	return string(plaintext), nil
}

// ColumnAAD binds a ciphertext to one column of one row.
func ColumnAAD(table, column string, rowID [16]byte) []byte {
	aad := make([]byte, 0, len(table)+len(column)+2+len(rowID))
	aad = append(aad, table...)
	aad = append(aad, '.')
	aad = append(aad, column...)
	aad = append(aad, ':')
	return append(aad, rowID[:]...)
}

func versionedAAD(version byte, aad []byte) []byte {
	out := make([]byte, 0, 1+len(aad))
	out = append(out, version)
	return append(out, aad...)
}
