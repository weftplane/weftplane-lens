# weftplane-lens

The telemetry plane of the [Weftplane](https://github.com/weftplane/weftplane)
platform: usage-v1 and OTLP ingest, token/cost metering storage, and the C9
query API ([docs/design.md](docs/design.md)).

Part of the [Weftplane](https://github.com/weftplane/weftplane) platform.

## Capabilities

- **usage-v1 ingest** (`internal/ingest`) — `POST /v1/ingest/usage`
  (§5.2): bearer auth, bare-array batches, per-record validation against the
  frozen producer contract (`api/schemas/usage-v1.json`), write-through ack
  (202 means durably persisted), and canonical-hash dedup so a crash-window
  redelivery is a no-op. Per-record violations ride the ack's `rejected`
  list and never fail the batch.
- **OTLP trace receivers** (`internal/otlp`) — OTLP/gRPC on 4317 and
  OTLP/HTTP on 4318 (`POST /v1/traces`). Per-cluster token bindings stamp
  cluster and workspace server-side; client identity claims are never trusted
  (§7.1). Invalid spans are dropped with a metric and reported via OTLP
  `partial_success`, never a retryable failure.
- **Postgres store** (`internal/store`) — the `lens` schema with embedded
  expand-only migrations applied at boot, plus a unified, deduplicated
  `token_usage` view over both metering sources (§5.3).
- **Redaction** (`internal/redact`) — credential-shaped material (bearer
  material, `api-key`/`x-api-key`/`authorization` forms, `sk-`-shaped
  provider keys including `sk-ant-`/`sk-proj-`/`sk-svcacct-`) is replaced
  with `[REDACTED]` in every free-text field before storage (§7.2).
- **Query API (C9)** (`internal/query`) — ConnectRPC on 9443 (§5.4):
  `QueryTraces`, `GetTrace`, `QueryTokenUsage` (optional group dimensions),
  `QueryCostRollup`, `QueryReconciliation`, and the internal-class
  `QueryErrorRate`. Deny-by-default scope-set authorization (§7.3); query
  guards bound page size, rows, result bytes (8 MiB), statement time (30 s),
  and per-workspace concurrency; cursors are HMAC-bound to the request that
  minted them and expire in 24 h.
- **Helm chart** (`chart/`) — one Deployment with the `lens-ingest` and
  `lens-api` Services, a single token Secret with fail-guards on token-bearing
  references, and no Kubernetes API access
  (`automountServiceAccountToken: false`).

## Running

```
LENS_DATABASE_URL=postgres://... LENS_INGEST_TOKENS=dev-token ./lens
```

Listeners: `:4318` usage-v1 ingest + OTLP/HTTP, `:4317` OTLP/gRPC, `:8081`
ops (`/healthz`, `/readyz`, `/metrics`). The query listener on `:9443`
opens only when query tokens are configured (`LENS_QUERY_TOKENS`) and
`LENS_CURSOR_KEY` is set; without them ingest stays up and the query API is
disabled. OTLP ingest is token-bound via `LENS_OTLP_BINDINGS`; when unset,
OTLP denies all traffic while the usage-v1 endpoint stays up.

## Documentation

- [docs/design.md](docs/design.md) — component design
- [api/schemas/usage-v1.json](api/schemas/usage-v1.json) — the frozen
  producer contract Lens ingests
- [api/fixtures/usage-v1/](api/fixtures/usage-v1/) — golden valid/invalid
  records: the conformance package for producer CI
- [CHANGELOG.md](CHANGELOG.md) — release history
- [chart/README.md](chart/README.md) — Helm chart values

## Development

```sh
go build ./... && go vet ./... && go test ./...
```

The Postgres integration suite uses testcontainers and skips cleanly when
no Docker daemon is reachable.

## License

[Apache-2.0](LICENSE).
