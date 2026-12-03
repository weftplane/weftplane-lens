package query

import (
	"errors"
	"strings"
	"testing"
	"time"
)

// TestCursorRoundtrip: encode→decode preserves the keyset, kind-scoped.
func TestCursorRoundtrip(t *testing.T) {
	c := NewCursorCodec("test-key")
	now := time.Unix(1700000000, 0)
	tok := c.Encode("traces", "bind", now, 42, "dedup")
	ks, err := c.Decode("traces", tok, "bind", now.Add(time.Hour))
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !ks.TS.Equal(now) || ks.ID != 42 || ks.S != "dedup" {
		t.Fatalf("keyset mismatch: %+v", ks)
	}
	// Kind scoping: a traces cursor is not a usage cursor.
	if _, err := c.Decode("usage", tok, "bind", now.Add(time.Hour)); !errors.Is(err, errCursorFormat) {
		t.Fatalf("cross-kind replay must reject, got %v", err)
	}
}

// TestCursorBinding: a token minted under one request digest rejects
// under another — the same-arity cross-dims/cross-filter replay closure.
func TestCursorBinding(t *testing.T) {
	c := NewCursorCodec("test-key")
	now := time.Unix(1700000000, 0)
	tok := c.Encode("traces", "bind-a", now, 42, "dedup")
	if _, err := c.Decode("traces", tok, "bind-a", now.Add(time.Hour)); err != nil {
		t.Fatalf("same binding must decode: %v", err)
	}
	if _, err := c.Decode("traces", tok, "bind-b", now.Add(time.Hour)); !errors.Is(err, errCursorFormat) {
		t.Fatalf("binding mismatch must reject, got %v", err)
	}
	dt := c.EncodeDims("usage-groups", "bind-a", []string{"d1", "d2"})
	if _, err := c.DecodeDims("usage-groups", dt, "bind-b", now.Add(time.Hour)); !errors.Is(err, errCursorFormat) {
		t.Fatalf("dims binding mismatch must reject, got %v", err)
	}
	if _, err := c.DecodeDims("usage-groups", dt, "bind-a", now.Add(time.Hour)); err != nil {
		t.Fatalf("dims same binding must decode: %v", err)
	}
}

// TestCursorTamperAndExpiry: forgeries and stale tokens reject with
// value-free errors.
func TestCursorTamperAndExpiry(t *testing.T) {
	c := NewCursorCodec("test-key")
	now := time.Unix(1700000000, 0)
	c.now = func() time.Time { return now }
	tok := c.Encode("traces", "bind", now, 1, "")
	if _, err := c.Decode("traces", tok, "bind", now.Add(25*time.Hour)); !errors.Is(err, errCursorExpired) {
		t.Fatalf("want expiry, got %v", err)
	}
	if _, err := c.Decode("traces", tok+"x", "bind", now.Add(time.Hour)); !errors.Is(err, errCursorFormat) {
		t.Fatalf("tampered token must reject, got %v", err)
	}
	other := NewCursorCodec("other-key")
	if _, err := other.Decode("traces", tok, "bind", now.Add(time.Hour)); !errors.Is(err, errCursorFormat) {
		t.Fatalf("wrong-key token must reject, got %v", err)
	}
	for _, garbage := range []string{"", ".", "abc", "a.b.c"} {
		if _, err := c.Decode("traces", garbage, "bind", now); !errors.Is(err, errCursorFormat) {
			t.Fatalf("garbage %q must reject, got %v", garbage, err)
		}
	}
}

// TestValidateCursorKey pins the short-key fix: short keys reject
// at load with a value-free error.
func TestValidateCursorKey(t *testing.T) {
	if err := ValidateCursorKey(strings.Repeat("k", 32)); err != nil {
		t.Fatalf("32-char key must pass: %v", err)
	}
	if err := ValidateCursorKey(strings.Repeat("k", 31)); err == nil {
		t.Fatal("31-char key must reject")
	}
	if err := ValidateCursorKey(""); err == nil {
		t.Fatal("empty key must reject")
	}
	if err := ValidateCursorKey("secret"); err == nil || strings.Contains(err.Error(), "secret") {
		t.Fatalf("error must be value-free: %v", err)
	}
}

// TestMintRequestIDShape: v4-shaped, lowercase hex with dashes.
func TestMintRequestIDShape(t *testing.T) {
	id := mintRequestID()
	if len(id) != 36 {
		t.Fatalf("len %d", len(id))
	}
	if id[8] != '-' || id[13] != '-' || id[18] != '-' || id[23] != '-' {
		t.Fatalf("shape %q", id)
	}
	if id[14] != '4' {
		t.Fatalf("version nibble %q", id)
	}
}

// TestSanitizeHeader: CR/LF strips (no response splitting), length caps.
func TestSanitizeHeader(t *testing.T) {
	if got := sanitizeHeader("abc\r\nEvil: 1"); got != "abc" {
		t.Fatalf("CRLF not stripped: %q", got)
	}
	if got := sanitizeHeader(strings.Repeat("x", 200)); len(got) != 128 {
		t.Fatalf("length not capped: %d", len(got))
	}
	if got := sanitizeHeader("fine-value"); got != "fine-value" {
		t.Fatalf("passthrough broken: %q", got)
	}
}
