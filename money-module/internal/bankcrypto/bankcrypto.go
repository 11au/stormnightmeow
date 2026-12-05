// Package bankcrypto encrypts banking details at rest with AES-256-GCM.
package bankcrypto

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"errors"
	"fmt"
)

const keySize = 32 // AES-256

// ErrDecrypt is deliberately generic so callers never leak why decryption failed.
var ErrDecrypt = errors.New("bankcrypto: decryption failed")

type Cipher struct {
	aead cipher.AEAD
}

func New(key []byte) (*Cipher, error) {
	if len(key) != keySize {
		return nil, fmt.Errorf("bankcrypto: key must be %d bytes", keySize)
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, fmt.Errorf("bankcrypto: init cipher: %w", err)
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, fmt.Errorf("bankcrypto: init gcm: %w", err)
	}
	return &Cipher{aead: aead}, nil
}

// Encrypt returns nonce || ciphertext. aad binds the value to its row and
// column so ciphertext cannot be copied between records.
func (c *Cipher) Encrypt(plaintext, aad []byte) ([]byte, error) {
	nonce := make([]byte, c.aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, fmt.Errorf("bankcrypto: generate nonce: %w", err)
	}
	return c.aead.Seal(nonce, nonce, plaintext, aad), nil
}

func (c *Cipher) Decrypt(sealed, aad []byte) ([]byte, error) {
	ns := c.aead.NonceSize()
	if len(sealed) < ns+c.aead.Overhead() {
		return nil, ErrDecrypt
	}
	plaintext, err := c.aead.Open(nil, sealed[:ns], sealed[ns:], aad)
	if err != nil {
		return nil, ErrDecrypt
	}
	return plaintext, nil
}

// AAD builds associated data from a record ID and column name.
func AAD(recordID [16]byte, column string) []byte {
	out := make([]byte, 0, len(recordID)+1+len(column))
	out = append(out, recordID[:]...)
	out = append(out, ':')
	return append(out, column...)
}