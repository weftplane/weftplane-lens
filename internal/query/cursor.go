package query

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/weftplane/weftplane-lens/internal/store"
)

// cursorTTL is the §5.4 cursor lifetime: opaque and time-bounded.
const cursorTTL = 24 * time.Hour

var (
	errCursorFormat  = errors.New("query: invalid page token")
	errCursorExpired = errors.New("query: page token expired")
)

// minCursorKeyLen bounds the entropy of the HMAC input: a short
// LENS_CURSOR_KEY makes tokens brute-forceable offline (the payload is
// public-shaped), so short keys are rejected at load, not at first
// forged-cursor attempt.
const minCursorKeyLen = 32

// ValidateCursorKey rejects short LENS_CURSOR_KEY values at load; the
// error is value-free (never echoes the key).
func ValidateCursorKey(key string) error {
	if len(key) < minCursorKeyLen {
		return errors.New("query: cursor key too short")
	}
	return nil
}

// CursorCodec produces opaque page tokens: base64url(payload).base64url(
// HMAC-SHA256). The kind field separates cursors per method so a token
// minted by one query cannot be replayed into another. Payloads carry no
// data — only a keyset position and an expiry.
type CursorCodec struct {
	key []byte
	now func() time.Time // injectable for expiry tests
}

// NewCursorCodec derives the signing key from LENS_CURSOR_KEY material.
func NewCursorCodec(key string) *CursorCodec {
	sum := sha256.Sum256([]byte("lens-cursor:" + key))
	return &CursorCodec{key: sum[:], now: time.Now}
}

type cursorPayload struct {
	Kind string    `json:"k"`
	Exp  int64     `json:"e"`
	TS   time.Time `json:"t"`
	ID   int64     `json:"i"`
	S    string    `json:"s"`
	D    []string  `json:"d,omitempty"` // group-mode dim tuple
	H    string    `json:"h,omitempty"` // request-binding digest
}

// cursorBinding derives the request-identity digest bound into every
// cursor: SHA-256 over length-prefixed parts (defeating concatenation
// ambiguity), truncated to 16 bytes. A token minted under one filter set
// is value-free-rejected when replayed under another — this closes the
// same-arity cross-dims replay that kind+arity checks alone pass.
func cursorBinding(parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		fmt.Fprintf(h, "%d:%s;", len(p), p)
	}
	return base64.RawURLEncoding.EncodeToString(h.Sum(nil)[:16])
}

func (c *CursorCodec) seal(p cursorPayload) string {
	b, _ := json.Marshal(p)
	mac := hmac.New(sha256.New, c.key)
	body := base64.RawURLEncoding.EncodeToString(b)
	mac.Write([]byte(body))
	return body + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

// Encode seals a keyset position bound to the request's filter digest
// (bind); exp is now+cursorTTL.
func (c *CursorCodec) Encode(kind, bind string, ts time.Time, id int64, s string) string {
	return c.seal(cursorPayload{Kind: kind, Exp: c.now().Add(cursorTTL).Unix(), TS: ts, ID: id, S: s, H: bind})
}

// EncodeDims seals a group-mode position: the last row's dim values in
// the query's canonical dim order. Dims cursors are kind-scoped apart
// from record-mode ones so neither replays into the other's parser.
func (c *CursorCodec) EncodeDims(kind, bind string, dims []string) string {
	return c.seal(cursorPayload{Kind: kind, Exp: c.now().Add(cursorTTL).Unix(), D: dims, H: bind})
}

// parse verifies the MAC, the kind, and the expiry. All failures are
// value-free (the token could carry attacker-chosen bytes; nothing about
// it is echoed).
func (c *CursorCodec) parse(kind, token string, now time.Time) (cursorPayload, error) {
	dot := -1
	for i := 0; i < len(token); i++ {
		if token[i] == '.' {
			dot = i
			break
		}
	}
	if dot < 0 {
		return cursorPayload{}, errCursorFormat
	}
	body, sig := token[:dot], token[dot+1:]
	want, err := base64.RawURLEncoding.DecodeString(sig)
	if err != nil {
		return cursorPayload{}, errCursorFormat
	}
	mac := hmac.New(sha256.New, c.key)
	mac.Write([]byte(body))
	if !hmac.Equal(want, mac.Sum(nil)) {
		return cursorPayload{}, errCursorFormat
	}
	raw, err := base64.RawURLEncoding.DecodeString(body)
	if err != nil {
		return cursorPayload{}, errCursorFormat
	}
	var p cursorPayload
	if err := json.Unmarshal(raw, &p); err != nil || p.Kind != kind {
		return cursorPayload{}, errCursorFormat
	}
	if now.Unix() > p.Exp {
		return cursorPayload{}, errCursorExpired
	}
	return p, nil
}

// Decode verifies a record-mode token bound to the request digest,
// returning the keyset position. A bind mismatch is indistinguishable
// from a forgery (both value-free errCursorFormat).
func (c *CursorCodec) Decode(kind, token, bind string, now time.Time) (store.Keyset, error) {
	p, err := c.parse(kind, token, now)
	if err != nil {
		return store.Keyset{}, err
	}
	if p.H != bind {
		return store.Keyset{}, errCursorFormat
	}
	return store.Keyset{TS: p.TS, ID: p.ID, S: p.S}, nil
}

// DecodeDims verifies a group-mode token bound to the request digest,
// returning its dim tuple. A dims-kind token carrying no dims is
// malformed: every minted dims cursor has at least one dimension.
func (c *CursorCodec) DecodeDims(kind, token, bind string, now time.Time) ([]string, error) {
	p, err := c.parse(kind, token, now)
	if err != nil {
		return nil, err
	}
	if p.H != bind {
		return nil, errCursorFormat
	}
	if len(p.D) == 0 {
		return nil, errCursorFormat
	}
	return p.D, nil
}

// mintRequestID produces an X-Request-Id when the caller sent none.
func mintRequestID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	const hex = "0123456789abcdef"
	out := make([]byte, 0, 36)
	for i, c := range b {
		if i == 4 || i == 6 || i == 8 || i == 10 {
			out = append(out, '-')
		}
		out = append(out, hex[c>>4], hex[c&0x0f])
	}
	return string(out)
}
