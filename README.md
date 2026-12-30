# weftplane-lens

[![CI](https://github.com/weftplane/weftplane-lens/actions/workflows/ci.yml/badge.svg)](https://github.com/weftplane/weftplane-lens/actions/workflows/ci.yml)
[![Release](https://img.shields.io/github/v/release/weftplane/weftplane-lens)](https://github.com/weftplane/weftplane-lens/releases)
[![Go](https://img.shields.io/badge/go-1.27-00ADD8?logo=go&logoColor=white)](go.mod)
[![OCI](https://img.shields.io/badge/oci-ghcr.io%2Fweftplane%2Fweftplane--lens-blue)](https://github.com/weftplane/weftplane-lens/pkgs/container/weftplane-lens)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)

The telemetry plane of the [Weftplane](https://github.com/weftplane/weftplane)
platform: one binary for usage-v1 and OTLP ingest, quota enforcement, redaction
and opt-in body capture, token/cost metering, deploy-event consumption, and the
C9 query API ([docs/design.md](docs/design.md)).

Part of the [Weftplane](https://github.com/weftplane/weftplane) platform —
see the [platform documentation](https://github.com/weftplane/weftplane/tree/main/docs).

## Capabilities

- **usage-v1 ingest** (`internal/ingest`) — `POST /v1/ingest/usage`
  (§5.2): bearer auth, bare-array batches, per-record validation against the
  frozen producer contract (`api/schemas/usage-v1.json`), write-through ack
  (202 means durably persisted), and canonical-hash dedup so a crash-window
  redelivery is a no-op. Per-record violations ride the ack's `rejected`
  list and never fail the batch. Aggregate metering records and price-book
  resolution are supported for producers without per-call detail.
- **OTLP trace receivers** (`internal/otlp`) — OTLP/gRPC on 4317 and
  OTLP/HTTP on 4318 (`POST /v1/traces`). Per-cluster token bindings stamp
  cluster and workspace server-side; client identity claims are never trusted
  (§7.1). Invalid spans are dropped with a metric and reported via OTLP
  `partial_success`, never a retryable failure. Aggregate metering spans
  (`weftplane.ingest.aggregate`) and opt-in prompt/completion/tool bodies are
  converted to usage rows and `span_bodies`.
- **Ingest quotas** (`internal/quota`) — per-pod cluster/workspace token
  buckets for spans and request bytes (`LENS_QUOTA_*`), refused atomically
  per batch with HTTP 429 `application/problem+json`
  (`telemetry-quota-exceeded`, `Retry-After`) or gRPC `RESOURCE_EXHAUSTED`
  with a `retry-after` trailer.
- **Postgres store** (`internal/store`) — the `lens` schema with embedded
  expand-only migrations applied at boot; unified, deduplicated `token_usage`
  view over both metering sources (§5.3); `span_bodies`, `price_book`,
  `deploy_events`, `purge_ledger`, and `event_cursors`; NOLOGIN `lens_writer`
  and `lens_reader` roles; retention job and ledgered purge execution.
- **Redaction** (`internal/redact`) — ordered ruleset v2 covering credential
  material and PII (bearer/x-api-key/API-key/Authorization/provider keys,
  email, Luhn-checked cards, SSN, IBAN mod-97, cloud/provider tokens, JWT,
  phone, high-entropy secrets), replaced with `[REDACTED:{rule_id}]` before
  storage. Includes a leak guard, a 13-canary monitor (`LENS_CANARY_INTERVAL`),
  and per-workspace opt-in body capture with UTF-8 truncation and tier TTLs.
- **Deploy-event consumer** (`internal/events`) — internal-class streaming
  `IngestDeployEvents` on 9443 with durable per-source cursors, schema-major
  gating, redaction, idempotent `event_id` insert, and projection into
  `deploy_events` (§3.3).
- **Query API (C9)** (`internal/query`) — ConnectRPC on 9443 (§5.4):
  `QueryTraces`, `GetTrace`, `QueryTokenUsage` (optional group dimensions and
  aggregate rows), `QueryCostRollup`, `QueryReconciliation`, `QueryDeployEvents`,
  `ListPriceEntries`, `PutPriceEntry`, `RequestPurge`, `GetPurgeStatus`,
  `PutWorkspaceTelemetrySettings`, the internal-class `IngestDeployEvents`
  stream, and the internal-class `QueryErrorRate`. Deny-by-default scope-set
  authorization (§7.3): `RequestPurge` requires the `telemetry.admin`
  capability scope (or `platform`) in addition to workspace containment;
  query guards bound page size, rows, result bytes (8 MiB), statement time
  (30 s), and per-workspace concurrency; cursors are HMAC-bound to the
  request that minted them and expire in 24 h.
- **Helm charts** — `chart/` runs one Deployment with the `lens-ingest` and
  `lens-api` Services, quotas/retention/canary/settings env wiring, a single
  token Secret with fail-guards, a default-deny NetworkPolicy (DNS + Postgres
  egress only, query API 9443 ingress restricted to same-namespace pods by
  default unless `networkPolicy.ingress.queryFrom` adds peers), and no
  Kubernetes API access
  (`automountServiceAccountToken: false`). `charts/weftplane-lens-collector/`
  is the optional edge collector DaemonSet chart for T2/T3 topologies: it
  includes a root `storage-init` initContainer to chown/chmod the hostPath
  queue (or pre-create it as UID 10001) and a default NetworkPolicy allowing
  OTLP ingress, ops/metrics ingress, cluster DNS, and egress to the
  `lens.endpoint` host/port.

## Install

The chart is published as an OCI artifact at the image repository name. Pin the
version:

```sh
helm install weftplane-lens oci://ghcr.io/weftplane/weftplane-lens --version 1.0.2 \
  --namespace weftplane --create-namespace \
  --set database.urlSecret=lens-dsn \
  --set ingestToken.name=lens-ingest-token
```

Postgres must already exist and the DSN role must be able to migrate the
`lens` schema (or hold membership in `lens_writer`). The role-split migration
creates the NOLOGIN `lens_writer`/`lens_reader` roles, so a non-superuser
migration DSN needs `CREATEROLE`, or a superuser must pre-create those roles
(`create role lens_writer nologin; create role lens_reader nologin;`) before
first startup. See [chart/README.md](chart/README.md) for values, Secret
keys, database roles, query gating, and the collector DaemonSet chart.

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

Operations knobs: `LENS_QUOTA_*` (per-pod token buckets),
`LENS_RETENTION_*` (retention job interval and tier TTLs),
`LENS_CANARY_INTERVAL`, and `LENS_WORKSPACE_SETTINGS` (preloaded per-workspace
body opt-in/retention tiers). Env-seeded settings are static and do not expire;
entries pushed via `PutWorkspaceTelemetrySettings` expire after 60 s, after
which lookups fail closed (bodies off, 7-day tier) until refreshed.

## Documentation

- [docs/design.md](docs/design.md) — component design, contracts, security,
  operations, and open-question dispositions
- [api/schemas/usage-v1.json](api/schemas/usage-v1.json) — the frozen
  producer contract Lens ingests
- [api/fixtures/usage-v1/](api/fixtures/usage-v1/) — golden valid/invalid
  records: the conformance package for producer CI
- [chart/README.md](chart/README.md) — Lens Helm chart values and roles
- [charts/weftplane-lens-collector/README.md](charts/weftplane-lens-collector/README.md)
  — edge collector DaemonSet chart
- [CHANGELOG.md](CHANGELOG.md) — release history

## Development

```sh
go build ./... && go vet ./... && go test ./...
```

The Postgres integration suite uses testcontainers and skips cleanly when
no Docker daemon is reachable.

## License

[Apache-2.0](LICENSE).
