package banking

import (
	"errors"
	"strings"
	"testing"
)

func TestParseValid(t *testing.T) {
	cases := []struct {
		name                    string
		bsb, account, holder    string
		wantBSB, wantAcct, want string
	}{
		{"plain", "062000", "12345678", "Jane Citizen", "062-000", "12345678", "Jane Citizen"},
		{"hyphen bsb", "062-000", "123456", "Jane Citizen", "062-000", "123456", "Jane Citizen"},
		{"spaced bsb", " 062 000 ", "1234 5678", "  UNSW   DevSoc  ", "062-000", "12345678", "UNSW DevSoc"},
		{"nine digits", "733-000", "123-456-789", "O'Brien & Sons Pty. Ltd.", "733-000", "123456789", "O'Brien & Sons Pty. Ltd."},
		{"unicode name", "062000", "123456", "Zoë Nguyễn", "062-000", "123456", "Zoë Nguyễn"},
		{"short digit run in name", "062000", "123456", "Society 2027", "062-000", "123456", "Society 2027"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d, err := Parse(tc.bsb, tc.account, tc.holder)
			if err != nil {
				t.Fatalf("Parse: %v", err)
			}
			if d.BSB != tc.wantBSB || d.AccountNumber != tc.wantAcct || d.AccountHolderName != tc.want {
				t.Fatalf("got %+v", d)
			}
		})
	}
}

func TestParseInvalid(t *testing.T) {
	cases := []struct {
		name                 string
		bsb, account, holder string
		field                Field
	}{
		{"empty bsb", "", "123456", "Jane", FieldBSB},
		{"5 digit bsb", "06200", "123456", "Jane", FieldBSB},
		{"7 digit bsb", "0620001", "123456", "Jane", FieldBSB},
		{"letters in bsb", "06A-000", "123456", "Jane", FieldBSB},
		{"double separator bsb", "062--000", "123456", "Jane", FieldBSB},
		{"zero bsb", "000-000", "123456", "Jane", FieldBSB},
		{"empty account", "062000", "", "Jane", FieldAccountNumber},
		{"short account", "062000", "12345", "Jane", FieldAccountNumber},
		{"long account", "062000", "1234567890", "Jane", FieldAccountNumber},
		{"letters in account", "062000", "12345A78", "Jane", FieldAccountNumber},
		{"zero account", "062000", "000000", "Jane", FieldAccountNumber},
		{"empty name", "062000", "123456", "   ", FieldAccountHolderName},
		{"control char name", "062000", "123456", "Jane\x00Doe", FieldAccountHolderName},
		{"markup name", "062000", "123456", "<script>", FieldAccountHolderName},
		{"digits stuffed in name", "062000", "123456", "Jane 123456", FieldAccountHolderName},
		{"too long name", "062000", "123456", strings.Repeat("a", 141), FieldAccountHolderName},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse(tc.bsb, tc.account, tc.holder)
			var verr *ValidationError
			if !errors.As(err, &verr) {
				t.Fatalf("expected ValidationError, got %v", err)
			}
			if verr.Field != tc.field {
				t.Fatalf("field = %s, want %s", verr.Field, tc.field)
			}
		})
	}
}

func TestParseRejectsCardNumbers(t *testing.T) {
	const visaTest = "4111 1111 1111 1111"
	for name, args := range map[string][3]string{
		"pan as account": {"062000", visaTest, "Jane"},
		"pan in name":    {"062000", "123456", "Jane 4111111111111111"},
		"pan as bsb":     {"4111-1111-1111-1111", "123456", "Jane"},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := Parse(args[0], args[1], args[2]); !errors.Is(err, ErrCardData) {
				t.Fatalf("expected ErrCardData, got %v", err)
			}
		})
	}
}

func TestErrorsDoNotEchoValues(t *testing.T) {
	inputs := [][3]string{
		{"98765", "123456", "Jane"},
		{"062000", "98765432101", "Jane"},
		{"062000", "123456", "Jane 98765432"},
	}
	for _, in := range inputs {
		_, err := Parse(in[0], in[1], in[2])
		if err == nil {
			t.Fatalf("expected error for %v", in)
		}
		for _, v := range in {
			if v != "Jane" && strings.Contains(err.Error(), v) {
				t.Fatalf("error %q echoes input", err)
			}
		}
	}
}

func TestMaskAccountNumber(t *testing.T) {
	cases := map[string]string{
		"123456789": "****6789",
		"12345678":  "****5678",
		"1234567":   "****567",
		"123456":    "****456",
		"123":       "****",
	}
	for in, want := range cases {
		if got := MaskAccountNumber(in); got != want {
			t.Errorf("MaskAccountNumber(%s) = %s, want %s", in, got, want)
		}
	}
}

func TestFormatBSB(t *testing.T) {
	if got := FormatBSB("062000"); got != "062-000" {
		t.Fatalf("FormatBSB(062000) = %s", got)
	}
	if got := FormatBSB("062-000"); got != "062-000" {
		t.Fatalf("FormatBSB(062-000) = %s", got)
	}
}
