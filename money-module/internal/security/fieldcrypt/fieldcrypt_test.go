package fieldcrypt

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
)

func testKey(t *testing.T) []byte {
	t.Helper()
	key := make([]byte, keySize)
	if _, err := rand.Read(key); err != nil {
		t.Fatal(err)
	}
	return key
}

func newTestCipher(t *testing.T) *Cipher {
	t.Helper()
	c, err := New(testKey(t))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

func TestSealOpenRoundTrip(t *testing.T) {
	c := newTestCipher(t)
	aad := ColumnAAD("bank_details", "account_number", [16]byte{1})

	env, err := c.SealString("12345678", aad)
	if err != nil {
		t.Fatalf("Seal: %v", err)
	}
	if bytes.Contains(env, []byte("12345678")) {
		t.Fatal("envelope contains plaintext")
	}
	if env[0] != currentVersion {
		t.Fatalf("version byte = %d", env[0])
	}
	got, err := c.OpenString(env, aad)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if got != "12345678" {
		t.Fatalf("round trip = %q", got)
	}
}

func TestSealUsesFreshNonce(t *testing.T) {
	c := newTestCipher(t)
	aad := ColumnAAD("t", "c", [16]byte{})
	a, _ := c.SealString("same", aad)
	b, _ := c.SealString("same", aad)
	if bytes.Equal(a, b) {
		t.Fatal("two seals of the same plaintext are identical")
	}
}

func TestOpenRejectsWrongBinding(t *testing.T) {
	c := newTestCipher(t)
	row1 := ColumnAAD("bank_details", "bsb", [16]byte{1})
	env, _ := c.SealString("062000", row1)

	cases := map[string][]byte{
		"other row":    ColumnAAD("bank_details", "bsb", [16]byte{2}),
		"other column": ColumnAAD("bank_details", "account_number", [16]byte{1}),
		"no aad":       nil,
	}
	for name, aad := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := c.Open(env, aad); !errors.Is(err, ErrDecrypt) {
				t.Fatalf("expected ErrDecrypt, got %v", err)
			}
		})
	}
}

func TestOpenRejectsTamperingAndWrongKey(t *testing.T) {
	c := newTestCipher(t)
	aad := ColumnAAD("t", "c", [16]byte{9})
	env, _ := c.SealString("secret", aad)

	tampered := append([]byte(nil), env...)
	tampered[len(tampered)-1] ^= 0x01
	if _, err := c.Open(tampered, aad); !errors.Is(err, ErrDecrypt) {
		t.Fatalf("tampered: expected ErrDecrypt, got %v", err)
	}

	other := newTestCipher(t)
	if _, err := other.Open(env, aad); !errors.Is(err, ErrDecrypt) {
		t.Fatalf("wrong key: expected ErrDecrypt, got %v", err)
	}

	if _, err := c.Open(env[:minEnvelopeBytes-1], aad); !errors.Is(err, ErrMalformed) {
		t.Fatalf("short: expected ErrMalformed, got %v", err)
	}

	badVersion := append([]byte(nil), env...)
	badVersion[0] = 99
	if _, err := c.Open(badVersion, aad); !errors.Is(err, ErrMalformed) {
		t.Fatalf("version: expected ErrMalformed, got %v", err)
	}
}

func TestParseKey(t *testing.T) {
	key := testKey(t)
	valid := map[string]string{
		"hex":        hex.EncodeToString(key),
		"base64 std": base64.StdEncoding.EncodeToString(key),
		"base64 raw": base64.RawStdEncoding.EncodeToString(key),
		"base64 url": base64.URLEncoding.EncodeToString(key),
		"whitespace": "  " + base64.StdEncoding.EncodeToString(key) + "\n",
	}
	for name, encoded := range valid {
		t.Run(name, func(t *testing.T) {
			got, err := ParseKey(encoded)
			if err != nil {
				t.Fatalf("ParseKey: %v", err)
			}
			if !bytes.Equal(got, key) {
				t.Fatal("decoded key differs")
			}
		})
	}

	invalid := map[string]string{
		"empty":       "",
		"too short":   base64.StdEncoding.EncodeToString(key[:16]),
		"too long":    base64.StdEncoding.EncodeToString(append(key, 1)),
		"all zero":    base64.StdEncoding.EncodeToString(make([]byte, keySize)),
		"not encoded": strings.Repeat("!", 44),
	}
	for name, encoded := range invalid {
		t.Run(name, func(t *testing.T) {
			if _, err := ParseKey(encoded); !errors.Is(err, ErrKeyInvalid) {
				t.Fatalf("expected ErrKeyInvalid, got %v", err)
			}
		})
	}
}

func TestNewFromEnv(t *testing.T) {
	t.Setenv(KeyEnvVar, "")
	if _, err := NewFromEnv(); !errors.Is(err, ErrKeyMissing) {
		t.Fatalf("empty env: expected ErrKeyMissing, got %v", err)
	}

	encoded := base64.StdEncoding.EncodeToString(testKey(t))
	t.Setenv(KeyEnvVar, encoded)
	c, err := NewFromEnv()
	if err != nil {
		t.Fatalf("NewFromEnv: %v", err)
	}
	if _, err := c.SealString("x", nil); err != nil {
		t.Fatalf("Seal: %v", err)
	}
}

func TestErrorsNeverContainKeyMaterial(t *testing.T) {
	encoded := base64.StdEncoding.EncodeToString(testKey(t)[:20])
	_, err := ParseKey(encoded)
	if err == nil || strings.Contains(err.Error(), encoded) {
		t.Fatalf("error leaks key material: %v", err)
	}
}
