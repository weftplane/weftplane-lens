package otlp

import (
	"errors"
	"testing"
)

// TestParseBindingsEmptyStringSentinel pins fix-4 completion: an UNSET
// LENS_OTLP_BINDINGS env var reaches ParseBindings as "", which must take
// the ErrNoBindings sentinel (warn + OTLP denies) — not a JSON syntax
// error that would exit(1) the process and take usage-v1 down with it.
func TestParseBindingsEmptyStringSentinel(t *testing.T) {
	bs, err := ParseBindings("")
	if !errors.Is(err, ErrNoBindings) {
		t.Fatalf("want ErrNoBindings, got %v", err)
	}
	if bs != nil {
		t.Fatalf("bindings must be nil on the sentinel, got %+v", bs)
	}
}
