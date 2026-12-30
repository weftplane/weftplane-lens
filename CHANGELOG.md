# weftplane-lens — changelog

## v1.0.2 (2026-12-30)

### Added

- Ingest quota enforcement: per-pod cluster/workspace token buckets for spans
  and request bytes (`LENS_QUOTA_*`), atomic per-batch admission, HTTP 429
  `application/problem+json` (`telemetry-quota-exceeded`, `Retry-After`), and
  gRPC `RESOURCE_EXHAUSTED` with a `retry-after` trailer; metric
  `lens_ingest_quota_rejected_total{scope}`.
- Aggregate metering records: OTLP `weftplane.ingest.aggregate` spans with
  bucket/model/token/cost/project/release attributes convert to deduplicated
  usage rows and surface requests/tokens in `token_usage`.
- Full redaction ruleset v2 with ordered detectors and `[REDACTED:{rule_id}]`,
  leak guard, per-rule hit metrics, and a 13-canary monitor
  (`LENS_CANARY_INTERVAL`).
- Opt-in per-workspace span body capture (`weftplane.body.*` /
  `gen_ai.prompt|completion`), redacted, 16 KiB UTF-8 truncated, stored in
  `lens.span_bodies` with per-row retention tiers; workspace telemetry
  settings cache (60 s TTL, fail-closed) and `PutWorkspaceTelemetrySettings`
  internal-class RPC.
- Price book: effective-dated entries (`PutPriceEntry`/`ListPriceEntries`),
  overlap rejection, supersede semantics, as-of reads, ingest-side price
  resolution, and currency validation (USD default).
- Retention job with configurable table TTLs (`LENS_RETENTION_*`), metric
  `lens_retention_deleted_rows_total{table}`, and ledgered purge execution
  (`RequestPurge`/`GetPurgeStatus`) with pending→running→completed/failed states,
  bounded retries with backoff, bodies-first batched `ctid` deletes, and
  expected-count verification; metric `lens_purge_runs_total{status}`.
- Deploy-event consumer transport: internal-class client-streaming
  `IngestDeployEvents` on 9443 with durable cursors, schema-major gating,
  validation/redaction, idempotent `event_id` insertion, and
  `QueryDeployEvents`.
- Store migrations 003–008: aggregate columns/view updates, operations tables
  (`span_bodies`, `ingest_credentials`, `purge_ledger`, `event_cursors`),
  and NOLOGIN `lens_writer`/`lens_reader` roles (reader excludes body and
  credential tables).
- Helm chart: default-deny NetworkPolicy (ingress/egress with DNS and
  Postgres egress), quota/retention/canary/workspace-settings values and env
  wiring, and pod-level `imagePullSecrets` fix.
- Edge collector DaemonSet chart (`charts/weftplane-lens-collector`) with
  redaction, batching, persistent file-storage queue, retry, health checks,
  and hostPort options.
- Documentation: design status retitled current — v1.0.2, implementation status
  refreshed, open questions given dispositions, README badges/pitch/install
  docs, and chart README values table.

### Changed

- Redaction replaces matched material with rule-specific
  `[REDACTED:{rule_id}]` markers instead of a single marker.
- `usage-v1` and OTLP ingest reject over-quota batches before persistence;
  rejected batches do not advance counters.
- Workspace telemetry settings: env-seeded `LENS_WORKSPACE_SETTINGS` entries
  are static and no longer expire after 60 s; entries pushed via
  `PutWorkspaceTelemetrySettings` keep the 60 s fail-closed TTL.
- `RequestPurge` now requires the explicit `telemetry.admin` capability scope
  (or `platform`) in addition to workspace/project containment; a plain
  workspace-scoped token is denied.

### Fixed

- Aggregate metering canonical hash now includes `workspace_id`
  (`sha256("aggregate:" + workspace_id + ":" + aggregate_key)`) so same-bucket
  aggregates from different workspaces are not silently dropped as duplicates;
  workspace IDs are normalized to lower case when parsing OTLP bindings.
- `token_usage` view dedup now partitions by `(workspace_id, dedup_key)`,
  preventing cross-workspace wins and collisions in the view; migration
  `008_token_usage_workspace_partition` converges existing installs.
- Request-unit price resolution multiplies the request charge by
  `max(1, aggregate_requests)` for aggregate usage rows.
- Implemented purge lifecycle hardening: startup resumes `pending`/`running`
  purges, shutdown cancels and drains workers, per-purge advisory lock prevents
  concurrent workers across replicas, interrupted/failed attempts leave
  `pending` with `completed_at` null (terminal failures after 3 non-context
  attempts set `failed` + `completed_at`), and completion metrics label
  outcomes `completed`/`failed`/`pending`.
- Deploy-event stream: rejected envelopes now advance the cursor even when the
  event id is not a valid UUID (migration `006_cursor_text` makes
  `event_cursors.cursor_event_id` text); workspace/project authz is checked
  before the skipped-major freeze branch; event `data` must be a JSON object
  (`null`, arrays, and other non-object values are rejected as `invalid_data`),
  and the leak guard skips numeric JSON literals to avoid false PII hits.
- Leak guard (`ContainsCredential`) now checks every ruleset detector
  (credential and PII) instead of only credential rules.
- Chart quota values preserve fractional/integer rates via string-safe scalar
  rendering instead of `int64` truncation; restored `license: Apache-2.0` in
  `Chart.yaml`.
- Collector chart: added a root `storage-init` initContainer to chown/chmod the
  hostPath queue for UID 10001 (or documented pre-create alternative), and a
  default-deny NetworkPolicy allowing OTLP/health/metrics ingress, cluster DNS,
  and egress to the `lens.endpoint` port.
- Role split: revoked writer INSERT/UPDATE/DELETE on the non-updatable
  `token_usage` view (migration `007_role_view_privileges` converges existing
  installs); README/chart docs document `CREATEROLE` or pre-created
  `lens_writer`/`lens_reader` roles for non-superuser migration DSNs.
- `GetTrace` accepts 32-hex OTLP trace ids (16-byte OTLP id) in addition to
  the legacy uuid shape, so ids returned by `QueryTraces` can be fetched.
- OTLP/JSON ingest decodes hex `traceId`/`spanId`/`parentSpanId` (and their
  snake_case forms) as hex instead of base64, per the OTLP/JSON spec.

### Security

- `RequestPurge` capability enforcement (explicit `telemetry.admin` or
  `platform` scope plus workspace/project containment); `GetPurgeStatus` now
  fails closed on malformed scope JSON.
- Main chart NetworkPolicy now splits query (9443) ingress from ingest: 9443 is
  restricted to same-namespace pods by default (`networkPolicy.ingress.querySameNamespace`)
  plus explicit `networkPolicy.ingress.queryFrom` peers, while ingest `from`
  applies only to 4318/4317.
- Per-purge advisory lock and ledger state machine prevent concurrent or
  stuck purge execution and premature `completed_at` on failed attempts.

## v1.0.1 (2026-12-05)

Republish of the image and chart from the consolidated post-GA `main`.

### Fixed

- The chart self-provisions the shared ingest token: an explicitly
  configured token wins, a token already stored in a live secret is
  reused across upgrades (so it is never rotated under the gateway
  sink), and a fresh token is minted only when there is nothing to
  reuse.

## v1.0.0 (2026-11-27)

Observability: token/cost metering ingest and the trace query API.

## Added

- usage-v1 ingest endpoint (bearer auth, bare-array batches, canonical
  dedup) with write-through Postgres persistence.
- Native OTLP trace receivers with token-binding stamping and
  fingerprint-only logging for unbound ingest tokens.
- C9 query API (ConnectRPC) on :9443 with scope-set authz and
  group-mode dimensions keyset pagination; int64 wire pinning.
- Helm chart: lens-ingest and lens-api services sharing one ingest
  token Secret, with fail-guards on every token-bearing secret
  reference.

## Fixed

- Query cursors are bound to the request digest — same-arity replay and
  cross-filter cursor reuse are rejected; traces cursor mint/decode
  binding is symmetric.
- Vanished `groupBy` fields are rejected instead of silently ignored.
- Attempts/model strings are scrubbed and batch record counts bounded.
- Short `LENS_CURSOR_KEY` is rejected at load; resource values scrubbed
  and export caps enforced.

## Security

- Secret redaction covers hyphenated OpenAI key forms (`sk-proj-`,
  `sk-svcacct-`) alongside the standard prefix.
