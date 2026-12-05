package constants

import (
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"strings"
)

const (
	BankEncryptionKeyEnv = "MM_BANK_ENCRYPTION_KEY"
	bankKeySize          = 32 // AES-256
)
// Check for errors
var ErrBankKeyMissing = errors.New(BankEncryptionKeyEnv + " is not set")

// LoadBankEncryptionKey reads and validates the banking-details encryption key
func LoadBankEncryptionKey() ([]byte, error) {
	raw_key := strings.TrimSpace(os.Getenv(BankEncryptionKeyEnv))
	if raw_key == "" {
		return nil, ErrBankKeyMissing
	}
	// Decode back into base64 (text safe format)
	key, err := base64.StdEncoding.DecodeString(raw_key)
	if err != nil {
		return nil, fmt.Errorf("%s is not valid base64", BankEncryptionKeyEnv)
	}
	if len(key) != bankKeySize {
		return nil, fmt.Errorf(
			"%s must decode to %d bytes, got %d",
			BankEncryptionKeyEnv, bankKeySize, len(key),
		)
	}
	return key, nil
	
}