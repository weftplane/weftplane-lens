# weftplane-lens chart

One Deployment running the lens binary: usage-v1 + OTLP/HTTP on 4318,
OTLP/gRPC on 4317, the C9 query API (ConnectRPC) on 9443, and ops
(/healthz /readyz /metrics) on 8081. Postgres is the only dependency
(`lens` schema; expand-only migrations apply at boot).

## Services

Two Services front one Deployment; the names are the cross-repo contract
(the gateway chart's `lens.ingestURL` points at `lens-ingest`, and the
console/core query path at `lens-api`). Do not rename them.

| Service | Ports |
| --- | --- |
| `lens-ingest` | 4318 ingest (usage + OTLP/HTTP), 4317 OTLP/gRPC, 8081 ops |
| `lens-api` | 9443 query API |

## Secret keys

The chart renders one Secret (default name `lens-ingest-token`) with:

- `token` — the shared per-cluster ingest credential. The gateway chart's
  `lens.ingestTokenSecret` references this secret by name, key `token`.
  An empty `ingestToken.token` self-provisions: an explicitly configured
  token wins, a token already stored in the live secret is reused across
  upgrades (never rotated under the gateway sink), and a fresh random
  token is minted only when there is nothing to reuse.
- `tokens` — optional comma-separated ingest allowlist; the pod reads this
  key when set, `token` otherwise.
- `otlp-bindings` — `LENS_OTLP_BINDINGS` JSON (per-cluster OTLP tokens).
- `query-tokens` — `LENS_QUERY_TOKENS` JSON (scope-set bearer tokens).
- `cursor-key` — HMAC key for opaque query cursors; must be >= 32 chars
  (the process validates at load and exits 1 otherwise).

Token material only ever renders into the Secret — the Deployment spec
carries `secretKeyRef`s. To use a platform-provisioned Secret instead,
set `ingestToken.create=false` and keep the key names.

## Database

`database.url` (inline, dev convention: visible dev-only password) or
`database.urlSecret` (+ `urlSecretKey`, default `dsn`) — exactly one.
The platform's schema+DSN pass provisions the dev DSN.

## Query API gating

With no `queryTokens`, the 9443 listener never opens (ingest stays up);
a malformed `LENS_QUERY_TOKENS` payload is fatal (exit 1) — the process
fails closed rather than serving a half-configured surface.
