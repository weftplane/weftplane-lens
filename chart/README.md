# weftplane-lens chart

Chart version `1.0.2` (OCI `oci://ghcr.io/weftplane/weftplane-lens`). One Deployment running the
lens binary: usage-v1 + OTLP/HTTP on 4318, OTLP/gRPC on 4317, the C9 query API (ConnectRPC) on
9443, and ops (`/healthz`, `/readyz`, `/metrics`) on 8081. Postgres is the only dependency
(`lens` schema; embedded expand-only migrations apply at boot).

## Install

The chart is published as an OCI artifact at the image repository name. Pin the version:

```sh
helm install weftplane-lens oci://ghcr.io/weftplane/weftplane-lens --version 1.0.2 \
  --namespace weftplane --create-namespace \
  --set database.urlSecret=lens-dsn \
  --set ingestToken.name=lens-ingest-token
```

Postgres must already exist; either point `database.urlSecret` at a Secret key carrying a DSN
whose role can create/migrate the `lens` schema, or pre-create the schema and grant the DSN role
membership in `lens_writer` (see [Database roles](#database-roles)). The migration creates the
NOLOGIN `lens_writer` and `lens_reader` roles, so when migrating as a non-superuser the DSN role
needs `CREATEROLE` (or a superuser must pre-create those two roles first — see
[Database roles](#database-roles)). For a multi-cluster OTLP deployment set `otlpBindings` and
`ingestToken.create=true`; for the query API set `queryTokens` and `cursorKey` (both required
together). An air-gapped install mirrors the OCI artifact to the internal registry and passes
`--set image.repository=<internal>/weftplane-lens`.

Upgrade with the same pinned version; the token Secret reuses an existing `token` across
upgrades unless an explicit `ingestToken.token` is supplied.

## Services

Two Services front one Deployment; the names are the cross-repo contract (the gateway chart's
`lens.ingestURL` points at `lens-ingest`, and the console/core query path at `lens-api`). Do not
rename them.

| Service | Ports |
| --- | --- |
| `lens-ingest` | 4318 ingest (usage + OTLP/HTTP), 4317 OTLP/gRPC, 8081 ops |
| `lens-api` | 9443 query API |

## Values

| Key | Default | Description |
| --- | --- | --- |
| `replicaCount` | `1` | Number of Lens pods. Quotas are per-pod token buckets (multiply by replicas). |
| `fullnameOverride` | `""` | Overrides the `release-chart` resource name prefix. |
| `image.repository` | `ghcr.io/weftplane/weftplane-lens` | Lens image repository. |
| `image.tag` | `""` | Image tag; defaults to `v` + `.Chart.AppVersion`. |
| `image.pullPolicy` | `IfNotPresent` | Image pull policy. |
| `imagePullSecrets` | `[]` | Pod-level image pull secrets (for mirrored/private registries). |
| `ingestPort` | `4318` | usage-v1 + OTLP/HTTP listener port. |
| `otlpGrpcPort` | `4317` | OTLP/gRPC listener port. |
| `queryPort` | `9443` | ConnectRPC query API port. |
| `opsPort` | `8081` | Ops listener (`/healthz`, `/readyz`, `/metrics`). |
| `service.type` | `ClusterIP` | Type for both the `lens-ingest` and `lens-api` Services. |
| `serviceNames.ingest` | `lens-ingest` | Ingest Service name (gateway cross-repo contract; keep stable). |
| `serviceNames.api` | `lens-api` | Query API Service name (Core/Console contract; keep stable). |
| `ingestToken.create` | `true` | Render the token Secret. Set `false` to reference a platform-provisioned Secret with the same keys. |
| `ingestToken.name` | `lens-ingest-token` | Secret name for ingest/query/OTLP credential material. |
| `ingestToken.token` | `""` | Shared ingest token. Empty self-provisions: reuse live secret `token`, else mint 32 random chars. |
| `ingestToken.tokens` | `""` | Optional comma-separated ingest allowlist (`tokens` key); overrides `token` for `LENS_INGEST_TOKENS`. |
| `otlpBindings` | `""` | `LENS_OTLP_BINDINGS` JSON `[{token, cluster, workspace_id}]`. Unset = OTLP fail-closed; a malformed payload exits 1. |
| `queryTokens` | `""` | `LENS_QUERY_TOKENS` JSON `[{token, class, scopes}]`. Scopes: `platform`, `telemetry.admin`, `workspace:{uuid}`, `project:{uuid}`. Unset = 9443 listener never opens; malformed exits 1. |
| `cursorKey` | `""` | `LENS_CURSOR_KEY` HMAC key (>= 32 chars). Required when `queryTokens` is set; a lone key fails the render. |
| `database.url` | `""` | Inline Postgres DSN (`LENS_DATABASE_URL`); dev only. Takes precedence over `database.urlSecret` when set. |
| `database.urlSecret` | `""` | External Secret holding the Postgres DSN. |
| `database.urlSecretKey` | `dsn` | Key inside `database.urlSecret`. |
| `quota.clusterSpansPerSec` | `2000` | Per-cluster spans/s token-bucket rate (0 disables). |
| `quota.clusterBytesPerSec` | `8388608` | Per-cluster request-bytes/s token-bucket rate (8 MiB/s; 0 disables). |
| `quota.workspaceSpansPerSec` | `5000` | Per-workspace spans/s token-bucket rate (0 disables). |
| `quota.burstMultiplier` | `2` | Burst capacity as a multiple of each rate (>= 1). |
| `retention.interval` | `1h` | Retention job run interval (`LENS_RETENTION_INTERVAL`). |
| `retention.spansDays` | `30` | Spans TTL in days (0 disables). |
| `retention.usageMonths` | `13` | Usage-record TTL in months (0 disables). |
| `retention.deployEventsDays` | `90` | Deploy-event TTL in days (0 disables). |
| `retention.purgeLedgerMonths` | `25` | Purge-ledger TTL in months (0 disables). |
| `canary.interval` | `24h` | Redaction canary monitor interval (`LENS_CANARY_INTERVAL`). |
| `workspaceSettings` | `""` | Inline `LENS_WORKSPACE_SETTINGS` JSON (`{"<workspace-uuid>": {"store_bodies": true, "retention_days": 14}}`). Body storage is opt-in per workspace. Env-seeded entries are static (no TTL expiry); entries pushed via `PutWorkspaceTelemetrySettings` expire after 60 s, whereupon lookups fail closed until refreshed. |
| `workspaceSettingsSecret` | `""` | External Secret carrying the settings JSON instead of inline `workspaceSettings` (mutually exclusive). |
| `workspaceSettingsSecretKey` | `settings` | Key inside `workspaceSettingsSecret`. |
| `networkPolicy.enabled` | `true` | Render the default-deny ingress/egress NetworkPolicy. |
| `networkPolicy.ingress.from` | `[]` | Optional NetworkPolicyPeer list allowed to reach ingest (4318/4317); empty allows any source on those ports only. |
| `networkPolicy.ingress.querySameNamespace` | `true` | Allow same-namespace pods to reach the query API (9443). |
| `networkPolicy.ingress.queryFrom` | `[]` | Optional extra NetworkPolicyPeer list allowed to reach the query API (9443), combined with `querySameNamespace`; if both are off/empty no ingress rule permits 9443. |
| `networkPolicy.ingress.opsFrom` | `[]` | Optional NetworkPolicyPeer list allowed to scrape ops (8081); empty allows any source on that port only. |
| `networkPolicy.egress.dns.enabled` | `true` | Allow UDP/TCP 53 to cluster DNS. |
| `networkPolicy.egress.dns.namespace` | `kube-system` | Namespace label for the DNS rule. |
| `networkPolicy.egress.dns.podLabels` | `{k8s-app: kube-dns}` | Pod labels for the DNS rule. |
| `networkPolicy.egress.database.port` | `5432` | Postgres port allowed for egress. |
| `networkPolicy.egress.database.cidr` | `""` | Optional `ipBlock` CIDR restricting DB egress; empty allows any destination on the DB port. |
| `resources.requests.cpu` / `memory` | `200m` / `256Mi` | Container resource requests. |
| `resources.limits.cpu` / `memory` | `1` / `512Mi` | Container resource limits. |
| `probes.livenessPath` | `/healthz` | Liveness probe path on the ops port. |
| `probes.readinessPath` | `/readyz` | Readiness probe path on the ops port. |
| `serviceAccount.create` | `true` | Create a ServiceAccount (`automountServiceAccountToken: false`). |
| `serviceAccount.name` | `""` | ServiceAccount name override. |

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

## Database roles

The migrations create two NOLOGIN roles in the database:

- `lens_writer` — Lens components only: USAGE + CREATE on schema `lens`, SELECT/INSERT/UPDATE/DELETE on its tables and sequences, and default privileges for future tables. `lens_writer` is SELECT-only on the `token_usage` view — its INSERT/UPDATE/DELETE grants on that non-updatable view are revoked (migration 007 re-applies the revoke on databases that recorded migration 005 before this correction).
- `lens_reader` — SELECT-only escape hatch, disabled by default. Grant membership plus LOGIN explicitly (and log that act) when an operator needs BI export. It is excluded from `span_bodies`, `ingest_credentials`, and `schema_migrations`; the `token_usage` view remains selectable.

Lens's DSN role should either own the `lens` schema (migration path) or be granted membership in `lens_writer`. No other component's role is granted anything in `lens`. The chart's NetworkPolicy denies egress except DNS and the Postgres port; set `networkPolicy.egress.database.cidr` when Postgres is outside the pod network. Query API ingress on 9443 is restricted to same-namespace pods by default (`networkPolicy.ingress.querySameNamespace`); add `networkPolicy.ingress.queryFrom` peers for cross-namespace callers, or disable same-namespace access and leave `queryFrom` empty to deny 9443 at the network layer.

### Migrating as a non-superuser

Migration 005 runs `CREATE ROLE lens_writer NOLOGIN` / `CREATE ROLE lens_reader NOLOGIN`, which
requires `CREATEROLE` (or superuser) on the Postgres instance. If the DSN role owns the `lens`
schema but is not a superuser, either grant it `CREATEROLE`:

```sql
alter role <dsn_role> createrole;
```

or have a superuser pre-create the two roles before the first Lens startup (migration 005 is
idempotent and grants privileges to the existing roles):

```sql
create role lens_writer nologin;
create role lens_reader nologin;
```

The role-split migration does not grant the DSN role membership in `lens_writer`; the schema
owner is the migration role, and `lens_writer`/`lens_reader` remain NOLOGIN unless an operator
explicitly grants `LOGIN`/membership.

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

## Collector DaemonSet

For T2/T3 topologies, install the companion edge collector chart from
[`charts/weftplane-lens-collector`](../charts/weftplane-lens-collector/README.md): a
per-cluster DaemonSet that redacts at the edge, buffers to disk, and forwards OTLP to this
chart's `lens-ingest` Service. T0/T1 deployments that send OTLP directly do not need it.
