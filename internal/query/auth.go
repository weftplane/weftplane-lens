package query

import (
	"context"
	"strings"

	"connectrpc.com/connect"
)

// BearerAuth authenticates every request against the token list and
// injects the parsed Principal into the handler context. Failures are
// value-free (errUnauthorized): no token material, no reason detail.
func BearerAuth(tokens []Token) connect.Interceptor {
	return &authInterceptor{tokens: tokens}
}

type authInterceptor struct{ tokens []Token }

func (a *authInterceptor) inject(ctx context.Context, header valueCarrier) context.Context {
	token := bearerToken(header.Get("Authorization"))
	if token == "" {
		return ctx
	}
	t := Lookup(a.tokens, token)
	if t == nil {
		return ctx
	}
	p, err := NewPrincipal(t.Scopes)
	if err != nil {
		// Unreachable for tokens that passed ParseQueryTokens (scopes are
		// validated at load); stay fail-closed regardless.
		return ctx
	}
	p.Class = t.Class
	p.ID = t.PrincipalID
	return context.WithValue(ctx, principalKey{}, &p)
}

func (a *authInterceptor) WrapUnary(next connect.UnaryFunc) connect.UnaryFunc {
	return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
		return next(a.inject(ctx, req.Header()), req)
	}
}

func (a *authInterceptor) WrapStreamingClient(next connect.StreamingClientFunc) connect.StreamingClientFunc {
	return next
}

func (a *authInterceptor) WrapStreamingHandler(next connect.StreamingHandlerFunc) connect.StreamingHandlerFunc {
	return func(ctx context.Context, conn connect.StreamingHandlerConn) error {
		return next(a.inject(ctx, conn.RequestHeader()), conn)
	}
}

// valueCarrier is the Header()/Get subset both request-header types and
// http.Header satisfy.
type valueCarrier interface {
	Get(key string) string
}

// bearerToken extracts the bearer credential; anything that is not a
// well-formed Bearer value authenticates as nothing.
func bearerToken(header string) string {
	const prefix = "Bearer "
	if !strings.HasPrefix(header, prefix) {
		return ""
	}
	return strings.TrimPrefix(header, prefix)
}
