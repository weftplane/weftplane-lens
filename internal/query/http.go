package query

import (
	"net/http"
	"strings"

	"connectrpc.com/connect"

	lensv1connect "github.com/weftplane/weftplane-lens/internal/query/lensv1/lensv1connect"
)

// Mount returns the 9443 handler: the LensQuery ConnectRPC routes behind
// bearer auth, with the echo wrapper (every response carries
// X-Request-Id and traceparent).
func Mount(svc *Service, tokens []Token) http.Handler {
	handler := http.NewServeMux()
	path, h := lensv1connect.NewLensQueryHandler(svc, connect.WithInterceptors(BearerAuth(tokens)))
	handler.Handle(path, h)
	return echoHeaders(handler)
}

// echoHeaders sets the response echo headers before the connect handler
// writes: X-Request-Id echoes a sanitized inbound value (or mints one)
// and traceparent echoes a well-formed inbound value (or mints one).
func echoHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rid := sanitizeHeader(r.Header.Get("X-Request-Id"))
		if rid == "" {
			rid = mintRequestID()
		}
		w.Header().Set("X-Request-Id", rid)
		tp := r.Header.Get("traceparent")
		if !traceparentShape(tp) {
			tp = "00-" + mintRequestID() + "-" + mintRequestID()[:16] + "-01"
		}
		w.Header().Set("traceparent", tp)
		next.ServeHTTP(w, r)
	})
}

// traceparentShape is the W3C shape check (version-traceid-spanid-flags,
// hex); a malformed inbound value is replaced, never echoed.
func traceparentShape(tp string) bool {
	if len(tp) != 55 {
		return false
	}
	parts := strings.Split(tp, "-")
	if len(parts) != 4 || len(parts[0]) != 2 || len(parts[1]) != 32 || len(parts[2]) != 16 || len(parts[3]) != 2 {
		return false
	}
	for _, p := range parts {
		for _, c := range p {
			if !strings.ContainsRune("0123456789abcdef", c) {
				return false
			}
		}
	}
	return parts[0] == "00"
}
