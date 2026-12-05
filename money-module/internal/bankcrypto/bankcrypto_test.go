package bankcrypto

import (
	"bytes"
	"crypto/rand"
	"errors"
	"testing"
)

func newTestCipher(t *testing.T) *Cipher {
	t.Helper()
	key := make([]byte, keySize)
	if _, err := rand.Read(key); err != nil {
		t.Fatal(err)
	}
	c, err := New(key)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestRoundTrip(t *testing.T) {
	c := newTestCipher(t)
	aad := AAD([16]byte{1}, "account_number")
	sealed, err := c.Encrypt([]byte("12345678"), aad)
	if err != nil {
		t.Fatal(err)
	}
	got, err := c.Decrypt(sealed, aad)
	if err != nil || !bytes.Equal(got, []byte("12345678")) {
		t.Fatalf("round trip failed: %v", err)
	}
}

func TestWrongAADFails(t *testing.T) {
	c := newTestCipher(t)
	sealed, _ := c.Encrypt([]byte("12345678"), AAD([16]byte{1}, "account_number"))
	if _, err := c.Decrypt(sealed, AAD([16]byte{2}, "account_number")); !errors.Is(err, ErrDecrypt) {
		t.Fatal("expected decrypt failure for wrong record")
	}
}

func TestTamperFails(t *testing.T) {
	c := newTestCipher(t)
	aad := AAD([16]byte{1}, "bsb")
	sealed, _ := c.Encrypt([]byte("123456"), aad)
	sealed[len(sealed)-1] ^= 0xFF
	if _, err := c.Decrypt(sealed, aad); !errors.Is(err, ErrDecrypt) {
		t.Fatal("expected decrypt failure for tampered data")
	}
}

func TestNonceIsUnique(t *testing.T) {
	c := newTestCipher(t)
	aad := AAD([16]byte{1}, "bsb")
	a, _ := c.Encrypt([]byte("123456"), aad)
	b, _ := c.Encrypt([]byte("123456"), aad)
	if bytes.Equal(a, b) {
		t.Fatal("same plaintext produced identical ciphertext")
	}
}

func TestBadKeySize(t *testing.T) {
	if _, err := New(make([]byte, 16)); err == nil {
		t.Fatal("expected error for 16-byte key")
	}
}