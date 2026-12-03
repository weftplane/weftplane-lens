package query

import (
	"errors"
	"strings"
	"testing"
)

const secretToken = "lq-super-secret-token-value-00"

// TestParseQueryTokensEmptySentinel: an UNSET LENS_QUERY_TOKENS takes the
// ErrNoQueryTokens sentinel (query API disabled at startup), not a JSON
// syntax error.
func TestParseQueryTokensEmptySentinel(t *testing.T) {
	if _, err := ParseQueryTokens(""); !errors.Is(err, ErrNoQueryTokens) {
		t.Fatalf("want ErrNoQueryTokens, got %v", err)
	}
	if _, err := ParseQueryTokens("[]"); !errors.Is(err, ErrNoQueryTokens) {
		t.Fatalf("empty array is the sentinel too, got %v", err)
	}
}

// TestParseQueryTokensFailClosed: unknown classes and scope formats
// reject at load.
func TestParseQueryTokensFailClosed(t *testing.T) {
	for name, payload := range map[string]string{
		"unknown class":   `[{"token":"t","class":"admin","scopes":["platform"]}]`,
		"unknown scope":   `[{"token":"t","class":"human","scopes":["tenant:abc"]}]`,
		"bad ws uuid":     `[{"token":"t","class":"human","scopes":["workspace:nope"]}]`,
		"missing token":   `[{"class":"human","scopes":["platform"]}]`,
		"not an array":    `{"token":"t"}`,
		"trailing garble": `[{"token":"t","class":"human","scopes":["platform"]}] oops`,
	} {
		if _, err := ParseQueryTokens(payload); err == nil {
			t.Fatalf("%s: must reject", name)
		}
	}
	if _, err := ParseQueryTokens(`[{"token":"t","class":"internal","scopes":["platform"]}]`); err != nil {
		t.Fatalf("internal class valid: %v", err)
	}
}

// TestParseQueryTokensHygiene pins the token-hygiene rule for the
// query surface: no error path may echo token material.
func TestParseQueryTokensHygiene(t *testing.T) {
	payloads := []string{
		`[{"token":"` + secretToken + `","class":"bogus","scopes":[]}]`,
		`[{"token":"` + secretToken + `","class":"human","scopes":["bogus"]}]`,
		`garbage-with-` + secretToken,
	}
	for _, p := range payloads {
		_, err := ParseQueryTokens(p)
		if err == nil {
			t.Fatal("want rejection")
		}
		if strings.Contains(err.Error(), secretToken) {
			t.Fatalf("error echoes token material: %v", err)
		}
	}
}

// TestLookupConstantTime covers resolution + miss.
func TestLookupConstantTime(t *testing.T) {
	ts, err := ParseQueryTokens(`[{"token":"alpha","class":"human","scopes":["platform"]},{"token":"beta","class":"internal","scopes":["workspace:` + ws1 + `"]}]`)
	if err != nil {
		t.Fatal(err)
	}
	if got := Lookup(ts, "alpha"); got == nil || got.Class != ClassHuman {
		t.Fatalf("alpha lookup: %+v", got)
	}
	if got := Lookup(ts, "beta"); got == nil || got.Class != ClassInternal {
		t.Fatalf("beta lookup: %+v", got)
	}
	if Lookup(ts, "missing") != nil {
		t.Fatal("missing token must not resolve")
	}
}
