// Package banking validates and masks Australian bank account details.
//
// Validation errors name the offending field and the rule it broke, but
// never echo the submitted value, so they are safe to return to clients and
// to log.
package banking

import (
	"errors"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Field identifies an input field in a ValidationError.
type Field string

const (
	FieldBSB               Field = "bsb"
	FieldAccountNumber     Field = "account_number"
	FieldAccountHolderName Field = "account_holder_name"
)

const (
	accountNumberMinDigits = 6
	accountNumberMaxDigits = 9
	holderNameMaxRunes     = 140 // NPP account name limit
	holderNameMaxDigitRun  = 5   // longer digit runs look like account/card numbers
)

// ValidationError reports which field failed and why. It never contains the
// submitted value.
type ValidationError struct {
	Field  Field
	Reason string
}

func (e *ValidationError) Error() string {
	return string(e.Field) + ": " + e.Reason
}

// ErrCardData is returned when any field looks like a payment card number.
// The money module never stores card numbers (PAN) or CVVs.
var ErrCardData = errors.New(
	"payment card data is not accepted; provide an Australian BSB and account number",
)

// Details is a validated, normalised set of bank details.
type Details struct {
	BSB               string // "NNN-NNN"
	AccountNumber     string // 6-9 digits
	AccountHolderName string // trimmed, single-spaced
}

var (
	bsbPattern       = regexp.MustCompile(`^[0-9]{3}[- ]?[0-9]{3}$`)
	accountPattern   = regexp.MustCompile(`^[0-9]+(?:[- ][0-9]+)*$`)
	cardCandidate    = regexp.MustCompile(`[0-9](?:[ -]?[0-9]){11,18}`)
	nameAllowedPunct = "'’-.,&/()"
)

// Parse validates and normalises raw bank details.
func Parse(bsb, accountNumber, holderName string) (Details, error) {
	for _, v := range []string{bsb, accountNumber, holderName} {
		if containsCardNumber(v) {
			return Details{}, ErrCardData
		}
	}
	normBSB, err := NormalizeBSB(bsb)
	if err != nil {
		return Details{}, err
	}
	normAccount, err := NormalizeAccountNumber(accountNumber)
	if err != nil {
		return Details{}, err
	}
	normName, err := NormalizeHolderName(holderName)
	if err != nil {
		return Details{}, err
	}
	return Details{
		BSB:               normBSB,
		AccountNumber:     normAccount,
		AccountHolderName: normName,
	}, nil
}

// NormalizeBSB accepts "062000", "062-000" or "062 000" and returns "062-000".
func NormalizeBSB(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", &ValidationError{FieldBSB, "is required"}
	}
	if !bsbPattern.MatchString(s) {
		return "", &ValidationError{FieldBSB, "must be 6 digits, optionally written as NNN-NNN"}
	}
	digits := stripSeparators(s)
	if digits == "000000" {
		return "", &ValidationError{FieldBSB, "is not a valid BSB"}
	}
	return FormatBSB(digits), nil
}

// NormalizeAccountNumber accepts digits with optional single spaces or
// hyphens between groups and returns the digits only.
func NormalizeAccountNumber(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", &ValidationError{FieldAccountNumber, "is required"}
	}
	if !accountPattern.MatchString(s) {
		return "", &ValidationError{FieldAccountNumber, "must contain digits only"}
	}
	digits := stripSeparators(s)
	if len(digits) < accountNumberMinDigits || len(digits) > accountNumberMaxDigits {
		return "", &ValidationError{FieldAccountNumber, "must be 6 to 9 digits"}
	}
	if strings.Trim(digits, "0") == "" {
		return "", &ValidationError{FieldAccountNumber, "is not a valid account number"}
	}
	return digits, nil
}

// NormalizeHolderName trims and collapses whitespace and checks the
// character set.
func NormalizeHolderName(raw string) (string, error) {
	name := strings.Join(strings.Fields(raw), " ")
	if name == "" {
		return "", &ValidationError{FieldAccountHolderName, "is required"}
	}
	if !utf8.ValidString(name) {
		return "", &ValidationError{FieldAccountHolderName, "must be valid UTF-8"}
	}
	if utf8.RuneCountInString(name) > holderNameMaxRunes {
		return "", &ValidationError{FieldAccountHolderName, "must be at most 140 characters"}
	}
	digitRun := 0
	for _, r := range name {
		switch {
		case unicode.IsDigit(r):
			digitRun++
			if digitRun > holderNameMaxDigitRun {
				return "", &ValidationError{
					FieldAccountHolderName,
					"must not contain long digit sequences",
				}
			}
			continue
		case unicode.IsLetter(r), unicode.IsMark(r), r == ' ',
			strings.ContainsRune(nameAllowedPunct, r):
		default:
			return "", &ValidationError{
				FieldAccountHolderName,
				"contains characters that are not allowed",
			}
		}
		digitRun = 0
	}
	return name, nil
}

// FormatBSB renders a BSB as "NNN-NNN". Already-formatted values are returned
// unchanged, keeping reads backwards-compatible with legacy 6-digit records.
func FormatBSB(bsb string) string {
	if len(bsb) != 6 {
		return bsb
	}
	return bsb[:3] + "-" + bsb[3:]
}

// MaskAccountNumber returns a display-safe form that reveals at most the last
// 4 digits and never more than half of the number: "****5678" for 8-9
// digits, "****678" for 6-7 digits.
func MaskAccountNumber(accountNumber string) string {
	digits := stripSeparators(accountNumber)
	visible := 4
	if len(digits) < 8 {
		visible = 3
	}
	if len(digits) <= visible {
		return "****"
	}
	return "****" + digits[len(digits)-visible:]
}

func stripSeparators(s string) string {
	return strings.Map(func(r rune) rune {
		if r == '-' || r == ' ' {
			return -1
		}
		return r
	}, s)
}

// containsCardNumber reports whether s contains a 12-19 digit sequence that
// passes the Luhn check, i.e. something shaped like a payment card number.
func containsCardNumber(s string) bool {
	for _, match := range cardCandidate.FindAllString(s, -1) {
		digits := stripSeparators(match)
		if len(digits) >= 12 && len(digits) <= 19 && luhnValid(digits) {
			return true
		}
	}
	return false
}

func luhnValid(digits string) bool {
	sum := 0
	double := false
	for i := len(digits) - 1; i >= 0; i-- {
		d := int(digits[i] - '0')
		if double {
			d *= 2
			if d > 9 {
				d -= 9
			}
		}
		sum += d
		double = !double
	}
	return sum%10 == 0
}
