package requestctx

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestCallerFromDefaultsToAnonymousUnscoped(t *testing.T) {
	c := CallerFrom(context.Background())
	if c.Actor != AnonymousActor || c.Scoped {
		t.Fatalf("got %+v", c)
	}
}

func TestCanAccess(t *testing.T) {
	a, b := [16]byte{1}, [16]byte{2}

	unscoped := Caller{Actor: "svc"}
	if !unscoped.CanAccess(a, true) || !unscoped.CanAccess([16]byte{}, false) {
		t.Fatal("unscoped caller should see everything")
	}

	scoped := Caller{Actor: "svc", SocietyID: a, Scoped: true}
	if !scoped.CanAccess(a, true) {
		t.Fatal("scoped caller should see its own society")
	}
	if scoped.CanAccess(b, true) {
		t.Fatal("scoped caller must not see another society")
	}
	if scoped.CanAccess([16]byte{}, false) {
		t.Fatal("scoped caller must not see records owned by no society")
	}
}

func TestRoundTripThroughContext(t *testing.T) {
	want := Caller{Actor: "finance-pod", SocietyID: [16]byte{7}, Scoped: true}
	got := CallerFrom(WithCaller(context.Background(), want))
	if got != want {
		t.Fatalf("got %+v", got)
	}
}

func TestParseActor(t *testing.T) {
	for _, ok := range []string{"finance-pod", "svc:warchest/api", "user@devsoc.example", "a.b_c"} {
		if got, err := ParseActor(ok); err != nil || got != ok {
			t.Errorf("ParseActor(%q) = %q, %v", ok, got, err)
		}
	}
	if got, _ := ParseActor("  "); got != AnonymousActor {
		t.Errorf("blank actor = %q", got)
	}
	for _, bad := range []string{"has space", "semi;colon", "new\nline", strings.Repeat("a", 129)} {
		if _, err := ParseActor(bad); !errors.Is(err, ErrInvalidActor) {
			t.Errorf("ParseActor(%q) err = %v", bad, err)
		}
	}
}

func TestParseUUID(t *testing.T) {
	id, err := ParseUUID("11223344-5566-4788-89aa-bbccddeeff01")
	if err != nil {
		t.Fatal(err)
	}
	if id[0] != 0x11 || id[15] != 0x01 {
		t.Fatalf("got %x", id)
	}
	for _, bad := range []string{"", "not-a-uuid", "11223344556647888 9aabbccddeeff01", "1122334-45566-4788-89aa-bbccddeeff01", "zz223344-5566-4788-89aa-bbccddeeff01"} {
		if _, err := ParseUUID(bad); !errors.Is(err, ErrInvalidUUID) {
			t.Errorf("ParseUUID(%q) err = %v", bad, err)
		}
	}
}
