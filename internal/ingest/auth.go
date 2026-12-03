package ingest

import (
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
	"strings"
)

const bearerPrefix = "Bearer "

// authorized checks the bearer ingest token against the configured set
// (bearer everywhere — one mechanism, no cert ceremony).
// Comparison is constant-time over sha256 digests so token length leaks
// nothing.
func (h *Handler) authorized(r *http.Request) bool {
	auth := r.Header.Get("Authorization")
	token, ok := BearerToken(auth)
	if !ok {
		return false
	}
	for _, tok := range h.tokens {
		if ConstTimeEqual(token, tok) {
			return true
		}
	}
	return false
}

// BearerToken extracts the credential from an Authorization header value.
func BearerToken(auth string) (string, bool) {
	if len(auth) <= len(bearerPrefix) || !strings.EqualFold(auth[:len(bearerPrefix)], bearerPrefix) {
		return "", false
	}
	return auth[len(bearerPrefix):], true
}

// ConstTimeEqual compares two tokens without leaking length or prefix.
func ConstTimeEqual(a, b string) bool {
	ah := sha256.Sum256([]byte(a))
	bh := sha256.Sum256([]byte(b))
	return subtle.ConstantTimeCompare(ah[:], bh[:]) == 1
}
