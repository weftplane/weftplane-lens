// Package query serves the C9 query API (design-lens §5.4) on 9443 over
// ConnectRPC. Authorization is deny-by-default (§7.3): bearer tokens
// carry scope sets, the server re-validates containment on every
// request, and scope-denial errors are byte-identical whether the named
// workspace/project exists — no existence oracle. Token
// material never reaches errors or logs (the B2 hygiene pin).
package query

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/weftplane/weftplane-lens/internal/ingest"
)

// Token is one query credential: a bearer token, its identity class,
// and its scope set. The internal class is the sa/fleet allowlist shape
// (§5.4) — in dev no bearer token can carry it, so QueryErrorRate is
// unreachable except through synthetic contexts in tests; Phase-6 mTLS
// identity wiring swaps the transport, not the authz model.
type Token struct {
	Token       string   `json:"token"`
	Class       string   `json:"class"`
	Scopes      []string `json:"scopes"`
	PrincipalID string   `json:"principal_id,omitempty"`
}

// ErrNoQueryTokens is the fail-closed signal: with no tokens configured
// the query API is disabled at startup (no 9443 listener), while ingest
// surfaces stay up.
var ErrNoQueryTokens = errors.New("query: no query tokens configured")

// ParseQueryTokens decodes the LENS_QUERY_TOKENS payload (JSON array).
// Errors carry only positions/field names — encoding/json never echoes
// input values — so token material cannot reach the startup log.
// Unknown classes or scope formats reject the token HERE, at load:
// a malformed scope is a deploy-time fault, never a mid-query
// surprise.
func ParseQueryTokens(s string) ([]Token, error) {
	if s == "" {
		return nil, ErrNoQueryTokens
	}
	var ts []Token
	if err := json.Unmarshal([]byte(s), &ts); err != nil {
		return nil, fmt.Errorf("query: tokens are a JSON array of {token,class,scopes}: %w", err)
	}
	if len(ts) == 0 {
		return nil, ErrNoQueryTokens
	}
	for i, t := range ts {
		if t.Token == "" {
			return nil, fmt.Errorf("query: token %d needs a token value", i)
		}
		if t.Class != ClassHuman && t.Class != ClassInternal {
			return nil, fmt.Errorf("query: token %d class must be %q or %q", i, ClassHuman, ClassInternal)
		}
		if t.PrincipalID != "" && !uuidShape(t.PrincipalID) {
			return nil, fmt.Errorf("query: token %d principal_id must be a uuid", i)
		}
		if _, err := NewPrincipal(t.Scopes); err != nil {
			return nil, fmt.Errorf("query: token %d: %w", i, err)
		}
	}
	return ts, nil
}

// Lookup resolves a bearer token with a constant-time digest compare
// over every entry (mirrors ingest.authorized and otlp.Lookup).
func Lookup(ts []Token, token string) *Token {
	for i := range ts {
		if ingest.ConstTimeEqual(token, ts[i].Token) {
			return &ts[i]
		}
	}
	return nil
}
