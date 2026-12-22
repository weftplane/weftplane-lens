# weftplane-lens chart

Chart version `1.0.1`. One Deployment running the lens binary: usage-v1 + OTLP/HTTP on 4318,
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

The chart renders one Secret (default name `lens-ingest-token`, from
`ingestToken.name`) when `ingestToken.create=true`:

- `token` — the shared per-cluster ingest credential (`ingestToken.token`).
  The gateway chart's `lens.ingestTokenSecret` references this secret by
  name, key `token`. An empty `ingestToken.token` self-provisions: an
  explicitly configured token wins, a token already stored in a live secret
  is reused across upgrades (so it is never rotated under the gateway sink),
  and a fresh random 32-character token is minted only when there is nothing
  to reuse.
- `tokens` — optional comma-separated ingest allowlist
  (`ingestToken.tokens`); the pod reads this key when set, `token` otherwise.
- `otlp-bindings` — `LENS_OTLP_BINDINGS` JSON (per-cluster OTLP tokens),
  rendered from `otlpBindings` when set.
- `query-tokens` — `LENS_QUERY_TOKENS` JSON (scope-set bearer tokens),
  rendered from `queryTokens` when set.
- `cursor-key` — `LENS_CURSOR_KEY` HMAC key for opaque query cursors,
  rendered from `cursorKey` when `queryTokens` is set; must be >= 32 chars
  (the chart fails if `cursorKey` is set without `queryTokens`, and the
  process validates length at load and exits 1 otherwise).

Token material only ever renders into the Secret — the Deployment spec
carries `secretKeyRef`s. To use a platform-provisioned Secret instead,
set `ingestToken.create=false` and keep the key names above.

## Database

`database.url` (inline, dev convention: visible dev-only password) or
`database.urlSecret` (+ `urlSecretKey`, default `dsn`). The chart requires at
least one: `database.url` takes precedence when set, otherwise
`database.urlSecret` is used. The platform's schema+DSN pass provisions the
dev DSN.

## Query API gating

With no `queryTokens`, the 9443 listener never opens (ingest stays up);
a malformed `LENS_QUERY_TOKENS` payload is fatal (exit 1) — the process
fails closed rather than serving a half-configured surface. Setting
`queryTokens` requires `cursorKey` (>= 32 chars).

With no `otlpBindings`, OTLP ingest denies all traffic (fail-closed) while
the usage-v1 endpoint stays up; a malformed payload is fatal.
