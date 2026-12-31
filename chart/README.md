# weftplane-lens chart

Chart version `1.0.3` (OCI `oci://ghcr.io/weftplane/weftplane-lens`). One Deployment running the
lens binary: usage-v1 + OTLP/HTTP on 4318 (OTLP/HTTP `/v1/traces` only when OTLP is enabled),
OTLP/gRPC on 4317 (only when OTLP is enabled), the C9 query API (ConnectRPC) on
9443 (only when query tokens are enabled), and ops (`/healthz`, `/readyz`, `/metrics`) on 8081.
Postgres is the only dependency (`lens` schema; embedded expand-only migrations apply at boot).

## Install

The chart is published as an OCI artifact at the image repository name. Pin the version:

```sh
helm install weftplane-lens oci://ghcr.io/weftplane/weftplane-lens --version 1.0.3 \
  --namespace weftplane --create-namespace \
  --set database.urlSecret=lens-dsn \
  --set ingestToken.name=lens-ingest-token
```

Postgres must already exist; either point `database.urlSecret` at a Secret key carrying a DSN
whose role can create/migrate the `lens` schema, or pre-create the schema and grant the DSN role
membership in `lens_writer` (see [Database roles](#database-roles)). The migration creates the
NOLOGIN `lens_writer` and `lens_reader` roles, so when migrating as a non-superuser the DSN role
needs `CREATEROLE` (or a superuser must pre-create those two roles first — see
[Database roles](#database-roles)).

Both telemetry surfaces are off by default. The chart self-provisions the credential Secret
(`ingestToken.create=true`) from one structured block:

```yaml
telemetry:
  otlp:
    enabled: true
    token: ""            # empty = reuse stored `token` (else generate)
    cluster: cluster-a
    workspaceId: 11111111-1111-1111-1111-111111111111
  query:
    enabled: true
    token: ""            # empty = reuse stored `lens-query-token` (else generate)
    class: human         # schema: human | internal
    scopes: ["platform"]
    cursorKey: ""        # empty = reuse stored `cursor-key` (else generate >=32 chars)
```

```sh
helm install weftplane-lens oci://ghcr.io/weftplane/weftplane-lens --version 1.0.3 \
  --namespace weftplane --create-namespace \
  --set database.urlSecret=lens-dsn -f my-values.yaml
```

The legacy `otlpBindings` (raw JSON) and `queryTokens` + `cursorKey` values remain supported and
are mutually exclusive with the corresponding `telemetry.*.enabled=true`. An air-gapped install
mirrors the OCI artifact to the internal registry and passes
`--set image.repository=<internal>/weftplane-lens` (optionally `--set image.digest=sha256:...`).

Upgrade with the same pinned version; the Secret reuses stored `token`, `lens-query-token`, and
`cursor-key` values across upgrades unless explicit values are supplied, so tokens do not rotate.
To rotate a token/key, delete the Secret and run `helm upgrade`: values are minted fresh and the
`checksum/telemetry` pod annotation rolls Lens to pick them up.

## Services

Two Services front one Deployment; the names are the cross-repo contract (the gateway chart's
`lens.ingestURL` points at `lens-ingest`, and the console/core query path at `lens-api`). Do not
rename them.

| Service | Ports |
| --- | --- |
| `lens-ingest` | 4318 ingest (usage + OTLP/HTTP when OTLP is enabled), 4317 OTLP/gRPC (only when OTLP is enabled), 8081 ops |
| `lens-api` | 9443 query API (only when query tokens are enabled) |

The Services keep stable names and port definitions; when OTLP is disabled the process does not
open 4317 or mount `/v1/traces` on 4318, and when query is disabled it does not open 9443.

## Values

| Key | Default | Description |
| --- | --- | --- |
| `replicaCount` | `1` | Number of Lens pods. Quotas are per-pod token buckets (multiply by replicas). |
| `fullnameOverride` | `""` | Overrides the `release-chart` resource name prefix. |
| `image.repository` | `ghcr.io/weftplane/weftplane-lens` | Lens image repository. |
| `image.tag` | `""` | Image tag; defaults to `v` + `.Chart.AppVersion` (ignored when `image.digest` is set). |
| `image.digest` | `""` | Optional digest pin (`sha256:<64 lowercase hex>`). When set the image renders `repository@digest`; a malformed digest fails the render. |
| `image.pullPolicy` | `IfNotPresent` | Image pull policy. |
| `imagePullSecrets` | `[]` | Pod-level image pull secrets (for mirrored/private registries). |
| `ingestPort` | `4318` | usage-v1 + OTLP/HTTP listener port. |
| `otlpGrpcPort` | `4317` | OTLP/gRPC listener port. |
| `queryPort` | `9443` | ConnectRPC query API port. |
| `opsPort` | `8081` | Ops listener (`/healthz`, `/readyz`, `/metrics`). |
| `service.type` | `ClusterIP` | Type for both the `lens-ingest` and `lens-api` Services. |
| `serviceNames.ingest` | `lens-ingest` | Ingest Service name (gateway cross-repo contract; keep stable). |
| `serviceNames.api` | `lens-api` | Query API Service name (Core/Console contract; keep stable). |
| `ingestToken.create` | `true` | Render the token Secret. Set `false` to reference an external platform-provisioned Secret (see [Secret keys](#secret-keys); Helm does not validate its contents). |
| `ingestToken.name` | `lens-ingest-token` | Secret name for ingest/query/OTLP credential material. |
| `ingestToken.token` | `""` | Shared ingest token (explicit value must be >= 32 chars; shorter fails the render). Empty self-provisions: reuse live secret `token`, else mint 32 random chars. |
| `ingestToken.tokens` | `""` | Optional comma-separated ingest allowlist (`tokens` key); overrides `token` for `LENS_INGEST_TOKENS`. Each non-empty entry must be >= 32 chars. |
| `telemetry.otlp.enabled` | `false` | Enable OTLP via the structured block. With `ingestToken.create=true`, renders `otlp-bindings` JSON `[{token,cluster,workspace_id}]`. Mutually exclusive with legacy `otlpBindings`. |
| `telemetry.otlp.token` | `""` | Raw OTLP binding token (explicit value must be >= 32 chars). Empty reuses stored Secret `token` (else generates 32 random chars); explicit values win. |
| `telemetry.otlp.cluster` | `""` | Cluster name stamped on OTLP spans (required when `telemetry.otlp.enabled=true`). |
| `telemetry.otlp.workspaceId` | `""` | Workspace UUID attributed to OTLP spans (required and UUID-validated when enabled). |
| `telemetry.query.enabled` | `false` | Enable the C9 query API via the structured block. With `ingestToken.create=true`, renders `query-tokens`, `cursor-key`, and raw `lens-query-token`. Mutually exclusive with legacy `queryTokens`. |
| `telemetry.query.token` | `""` | Raw query bearer token (explicit value must be >= 32 chars). Empty reuses stored Secret `lens-query-token` (else generates 32 random chars); explicit values win. |
| `telemetry.query.class` | `human` | Query token identity class (`human` or `internal`; the `platform` access level is a scope, not a class). |
| `telemetry.query.scopes` | `["platform"]` | Query token scope set: `platform`, `telemetry.admin`, `workspace:{uuid}`, `project:{uuid}`. |
| `telemetry.query.cursorKey` | `""` | Cursor HMAC key (>= 32 chars; explicit value must be >= 32 chars or the render fails). Empty falls back to legacy `cursorKey`, stored Secret `cursor-key`, then generates 48 random chars. |
| `otlpBindings` | `""` | Legacy `LENS_OTLP_BINDINGS` JSON `[{token, cluster, workspace_id}]`. Unset = OTLP disabled (no `/v1/traces` route, no 4317 listener); malformed JSON or any token < 32 chars fails the render, and malformed JSON also exits 1 at startup. |
| `queryTokens` | `""` | Legacy `LENS_QUERY_TOKENS` JSON `[{token, class, scopes}]`. Scopes: `platform`, `telemetry.admin`, `workspace:{uuid}`, `project:{uuid}`. Unset = 9443 listener never opens; malformed JSON or any token < 32 chars fails the render, and malformed JSON also exits 1 at startup. |
| `cursorKey` | `""` | Legacy `LENS_CURSOR_KEY` HMAC key (>= 32 chars, validated at render and startup). Required when legacy `queryTokens` is set (also accepted with `telemetry.query.enabled` as a fallback); a lone key fails the render. |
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
| `networkPolicy.enabled` | `true` | Render the default-deny ingress/egress NetworkPolicy (must be a real boolean; a null or non-boolean value fails the render). |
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
`ingestToken.name`) when `ingestToken.create=true`. Keys are deterministic
per enabled surface so the Gateway and Console can reference them directly:

- `token` — the shared per-cluster ingest credential (`ingestToken.token`).
  Always present. The gateway chart's `lens.ingestTokenSecret` references this
  secret by name, key `token`. An empty `ingestToken.token` self-provisions:
  an explicitly configured token wins, a token already stored in a live secret
  is reused across upgrades (so it is never rotated under the gateway sink),
  and a fresh random 32-character token is minted only when there is nothing
  to reuse.
- `tokens` — optional comma-separated ingest allowlist
  (`ingestToken.tokens`); the pod reads this key when set, `token` otherwise.
- `otlp-bindings` — `LENS_OTLP_BINDINGS` JSON
  `[{"token":"...","cluster":"...","workspace_id":"<uuid>"}]`, rendered when
  `telemetry.otlp.enabled=true` (the binding token is `telemetry.otlp.token`,
  else the stored `token`, else a generated 32-char value) or from legacy
  `otlpBindings` when set.
- `query-tokens` — `LENS_QUERY_TOKENS` JSON
  `[{"token":"...","class":"human","scopes":["platform"]}]`, rendered when
  `telemetry.query.enabled=true` or from legacy `queryTokens` when set.
- `cursor-key` — `LENS_CURSOR_KEY` HMAC key (>= 32 chars) for opaque query
  cursors, rendered with `query-tokens`. For `telemetry.query.enabled` the key
  is `telemetry.query.cursorKey`, else legacy `cursorKey`, else the stored
  `cursor-key`, else 48 random chars.
- `lens-query-token` — raw query bearer token rendered when
  `telemetry.query.enabled=true` (the same token embedded in `query-tokens`),
  intended for the Console BFF (`WFP_LENS_QUERY_TOKEN`). Empty
  `telemetry.query.token` reuses stored `lens-query-token`, else generates 32
  random chars. Wire the Console with `console.lens.queryTokenSecret` pointing
  at this Secret (`lens-ingest-token`) and `console.lens.queryTokenKey` left at
  its default `lens-query-token`, or provide your own external Secret.

Upgrade stability and rotation:

- On upgrade the chart reads the live Secret with `lookup` and reuses stored
  `token`, `lens-query-token`, and `cursor-key` values, so upgrade never
  rotates credentials. Explicit values always win; changing one rewrites that
  key and rolls the pod.
- To rotate a token or key, delete the Secret (or remove the key) and run
  `helm upgrade`; fresh random values are minted.
- The Deployment carries a `checksum/telemetry` pod-template annotation over
  the telemetry configuration plus the live Secret data, computed at render
  time. It is a rollout trigger only (Lens rolls on the next `helm upgrade`
  render when the stored Secret data or configuration changes), not tamper
  protection: it does not monitor or prevent out-of-band Secret edits, and an
  external Secret patched after a render is picked up on the next render.
  On a fresh install no Secret exists at render time (`lookup` is empty), so
  the checksum omits stored data; the first later `helm upgrade` sees the
  stored Secret and performs one rolling restart (subsequent upgrades are
  stable).

Token material only ever renders into the Secret — the Deployment spec
carries `secretKeyRef`s. Explicit chart token values must be at least 32
characters: `ingestToken.token`, each `ingestToken.tokens` entry,
`telemetry.otlp.token`, `telemetry.query.token`,
`telemetry.query.cursorKey`, legacy `cursorKey`, and every `token` entry in
legacy `otlpBindings` / `queryTokens` JSON (malformed JSON also fails the
render). Empty values keep the generate/reuse behavior above. Query env vars
and the query port listener are gated on `telemetry.query.enabled` or legacy
`queryTokens`; OTLP env vars and the OTLP gRPC listener are gated on
`telemetry.otlp.enabled` or legacy `otlpBindings`.

### External Secret (`ingestToken.create=false`)

With `ingestToken.create=false` the chart renders no Secret and does not read
or validate its contents (the `lookup` for the checksum annotation is
best-effort and only feeds the rollout hash). Pre-create the external Secret
named by `ingestToken.name` with the keys the Deployment references for the
enabled surfaces:

| Key | Required when | Content |
| --- | --- | --- |
| `token` | always (unless `ingestToken.tokens` is set in values) | shared ingest bearer token, >= 32 chars |
| `tokens` | `ingestToken.tokens` is non-empty in values | comma-separated ingest allowlist; each entry >= 32 chars (replaces `token` for `LENS_INGEST_TOKENS`) |
| `otlp-bindings` | `telemetry.otlp.enabled=true` or legacy `otlpBindings` set | JSON `[{"token":"...","cluster":"...","workspace_id":"<uuid>"}]`; each token >= 32 chars, cluster non-empty, workspace_id UUID |
| `query-tokens` | `telemetry.query.enabled=true` or legacy `queryTokens` set | JSON `[{"token":"...","class":"human\|internal","scopes":[...]}]`; each token >= 32 chars |
| `cursor-key` | `telemetry.query.enabled=true` or legacy `queryTokens` set | cursor HMAC key, >= 32 chars |
| `lens-query-token` | `telemetry.query.enabled=true` and the Console BFF reads it | raw query bearer token matching an entry in `query-tokens` (Lens itself does not read this key) |

Helm does not validate external Secret contents, so the operator must ensure
the keys exist and every token is at least 32 characters. Server-side, Lens
enforces only `cursor-key` >= 32 chars at startup (`ValidateCursorKey`); it
accepts ingest, OTLP binding, and query tokens at any non-empty length and
validates their JSON shape (malformed payloads exit 1). The 32-character
minimum is therefore a chart-side guard for chart-supplied values, not a
runtime guarantee for externally managed Secrets — a residual gap.
`database.urlSecret` (key `database.urlSecretKey`, default `dsn`) and
`workspaceSettingsSecret` (key `workspaceSettingsSecretKey`, default
`settings`) are likewise external and unvalidated by Helm.

### NetworkPolicy and telemetry

The NetworkPolicy template ports are static: the ingest rule always includes
4318 and 4317, and the Services always declare them, while the 4317 listener
opens only when OTLP is enabled (with OTLP disabled nothing listens on 4317).
The 9443 query rule is rendered only when `querySameNamespace=true` or
`queryFrom` is non-empty; the default admits same-namespace pods only, so a
Console or Core caller in another namespace needs a
`networkPolicy.ingress.queryFrom` peer (namespace/pod selector) or 9443 stays
blocked at the network layer.

## Database roles

The migrations create two NOLOGIN roles in the database:

- `lens_writer` — Lens components only: USAGE + CREATE on schema `lens`, SELECT/INSERT/UPDATE/DELETE on its tables and sequences, and default privileges for future tables. `lens_writer` is SELECT-only on the `token_usage` view — its INSERT/UPDATE/DELETE grants on that non-updatable view are revoked (migration 007 re-applies the revoke on databases that recorded migration 005 before this correction).
- `lens_reader` — SELECT-only escape hatch, disabled by default. Grant membership plus LOGIN explicitly (and log that act) when an operator needs BI export. It is excluded from `span_bodies`, `ingest_credentials`, and `schema_migrations`; the `token_usage` view remains selectable.

Lens's DSN role should either own the `lens` schema (migration path) or be granted membership in `lens_writer`. No other component's role is granted anything in `lens`. The chart's NetworkPolicy denies egress except DNS and the Postgres port; `networkPolicy.egress.database.cidr` optionally restricts DB egress to that CIDR (empty allows any destination on the DB port). Query API ingress on 9443 is restricted to same-namespace pods by default (`networkPolicy.ingress.querySameNamespace`); add `networkPolicy.ingress.queryFrom` peers for cross-namespace callers, or disable same-namespace access and leave `queryFrom` empty to deny 9443 at the network layer.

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

With no query tokens (`telemetry.query.enabled=false` and `queryTokens` empty),
the 9443 listener never opens (ingest stays up); a malformed
`LENS_QUERY_TOKENS` payload is fatal (exit 1) — the process fails closed rather
than serving a half-configured surface. Legacy `queryTokens` requires
`cursorKey` (>= 32 chars); `telemetry.query.enabled` generates/reuses a cursor
key when `telemetry.query.cursorKey` is empty. The chart validates token class
(`human`/`internal`), scope grammar, and cursor-key length at render time, and
enforces the 32-character minimum on explicit token values and legacy JSON
token lists (external Secrets with `ingestToken.create=false` are not
validated by the chart or, for ingest/OTLP/query tokens, by the server).

With no OTLP bindings (`telemetry.otlp.enabled=false` and `otlpBindings`
empty), OTLP is disabled: Lens does not mount `/v1/traces` on 4318 and does
not open the 4317 gRPC listener (no OTLP listener; the Service and
NetworkPolicy port definitions stay static, but nothing binds 4317), while
usage-v1 and ops stay up. The `lens up` startup log names only the listeners
actually started. A malformed payload is fatal.

## Console wiring

When `telemetry.query.enabled=true` and `ingestToken.create=true`, the Secret
carries a raw `lens-query-token` key for the Console BFF. Point the Console
chart at the same Secret:

```sh
--set console.lens.queryUrl=http://lens-api:9443 \
--set console.lens.queryTokenSecret=lens-ingest-token \
--set console.lens.queryTokenKey=lens-query-token \
--set console.lens.egressNamespace=<lens-namespace>
```

The token is a query-token entry with the configured `class`/`scopes`
(default `human` + `platform`), so it can read across workspaces; the Console
keeps it server-side. If the Console runs in a different namespace from Lens,
the default NetworkPolicy (`networkPolicy.ingress.querySameNamespace=true`)
blocks it from 9443: add the Console namespace/pods as a
`networkPolicy.ingress.queryFrom` peer (the Console chart's
`console.lens.egressNamespace` only covers egress). With an external Secret
(`ingestToken.create=false`), supply a `lens-query-token` key yourself and
ensure it matches an entry in `query-tokens`.

## Collector DaemonSet

For T2/T3 topologies, install the companion edge collector chart from
[`charts/weftplane-lens-collector`](../charts/weftplane-lens-collector/README.md): a
per-cluster DaemonSet that redacts at the edge, buffers, and forwards OTLP to this
chart's `lens-ingest` Service. Its default queue is an unprivileged `emptyDir`; node-local
`hostPath` persistence and the root `storage-init` initContainer are opt-in, and collector/busybox
images are pinned by digest. T0/T1 deployments that send OTLP directly do not need it, and the
collector's default `otlphttp` exporter targets `:4318` (OTLP/HTTP), so it works only when OTLP
is enabled on this chart.
