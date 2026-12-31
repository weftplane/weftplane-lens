# Weftplane Lens — Design

Status: current — **v1.0.3** ([release](https://github.com/weftplane/weftplane-lens/releases/tag/v1.0.3)), including the gap-closure batch described below. Scope: telemetry ingest (OTel), the token/cost store (single-writer), the Lens query API (**C9** — agent telemetry semantic conventions + the Lens query API, §5–§6), deploy-event consumption, redaction/retention/purge, the price book, and the data plane behind Console dashboards and `wftctl` observability views. Parent design: [design-platform.md](https://github.com/weftplane/weftplane/blob/main/docs/design-platform.md) (in the [umbrella repo](https://github.com/weftplane/weftplane)); siblings: [Core](https://github.com/weftplane/weftplane-core), [Registry](https://github.com/weftplane/weftplane-registry), [Operator](https://github.com/weftplane/weftplane-operator), [Gate](https://github.com/weftplane/weftplane-gate), [Fleet](https://github.com/weftplane/weftplane-fleet), [Gateway](https://github.com/weftplane/weftplane-gateway).

## Implementation status (v1.0.0–v1.0.3)

Lens v1.0.0 implemented the observability sink end to end; v1.0.1 republished the image and chart with self-provisioned ingest-token reuse; v1.0.2 releases the gap-closure batch adding the remaining data-plane features:

- **usage-v1 ingest** (`internal/ingest`) — `POST /v1/ingest/usage` (§5.2): bearer auth, bare-array batches, per-record validation against the frozen producer contract (`api/schemas/usage-v1.json`, pinned by the fixture suite in `api/fixtures/`), write-through ack — 202 means durably persisted — and canonical-hash dedup so a crash-window redelivery is a no-op. The per-record quota request shares the atomic token-bucket limiter (§7.5).
- **Native OTLP receivers** (`internal/otlp`) — OTLP/gRPC on 4317 and OTLP/HTTP on 4318 (§5.1), started only when OTLP bindings are configured. With no bindings the OTLP surface is disabled (no `/v1/traces` route, no 4317 listener) while usage-v1 and ops stay up. Per-cluster token bindings stamp `cluster` and `workspace` server-side from the binding; client identity claims are never trusted (§7.1). Invalid spans are dropped with a metric and reported via OTLP `partial_success` — never a retryable transport failure. Aggregate metering rows (`weftplane.ingest.aggregate`) and opt-in span bodies (`weftplane.body.*`) are converted on the same path.
- **Postgres store** (`internal/store`) — the `lens` schema with embedded expand-only migrations, the unified, deduplicated `token_usage` view over both metering sources (§5.3, including aggregate rows), and the operational tables `span_bodies`, `ingest_credentials`, `purge_ledger`, and `event_cursors`. The §4.2 ClickHouse DDL remains the recorded scaling path for high-volume topologies and is deliberately not built.
- **Redaction** (`internal/redact`) — the versioned ordered ruleset (ruleset version 2) replaces credential-shaped and PII-shaped material with `[REDACTED:{rule_id}]` in every free-text field before storage (§7.2). Credential rules run unconditionally; the PII/high-entropy detectors, opt-in body storage (16 KiB UTF-8 cap + truncation flag + per-workspace 7/14/30-day tier), post-scrub leak-suspected drop, and a startup/periodic canary monitor are implemented. Lens never trusts upstream scrubbing.
- **C9 query API** (`internal/query`) — ConnectRPC on 9443: `QueryTraces`, `GetTrace` (with opt-in bodies), `QueryTokenUsage` (optional group dimensions, aggregate rows + request counts), `QueryCostRollup`, `QueryReconciliation`, internal-class `QueryErrorRate`, `QueryDeployEvents`, `PutPriceEntry`/`ListPriceEntries`, `RequestPurge`/`GetPurgeStatus`, the internal-class client-streaming `IngestDeployEvents`, and the internal-class `PutWorkspaceTelemetrySettings`. Authorization is deny-by-default scope sets with optional principal-id and platform/internal class plumbing (§7.3); guards bound page size, rows per query, result bytes, statement time, and per-workspace concurrency; cursors are HMAC-bound to the request that minted them and expire in 24 h.
- **Operations** — ingest quotas/rate limits (§7.5), price-book management and ingest-side price resolution (§5.6), asynchronous purge with a verified ledger (§5.7), background retention deletion with per-row body TTL (§4.3), the deploy-event consumer transport with a persisted cursor (§3.3), the `lens_writer`/`lens_reader` role split (§4.1, §7.4), a default-deny NetworkPolicy chart template, and the `weftplane-lens-collector` edge DaemonSet chart (§3.1).
- **Ops surface** — `/healthz`, `/readyz`, `/metrics` on 8081, with the metric set listed in §9.3.

Known boundaries and deferred items (recorded, not built):

- **Core-side integration (OQ1):** Core still owns the internal event-stream sender, the C1 proxy routes, the `telemetry.read`/`telemetry.admin` permission-matrix rows, and the sender that pushes `workspace.settings.telemetry` into Lens's internal settings RPC. Lens exposes the receiving RPCs and the 60 s fail-closed settings cache; the matching Core sender/routes are outside this repository.
- **Ingest-lag p95 SLO series and query-latency series** (§9.3) — quotas and refusal counters exist, but latency histograms are not yet instrumented.
- **Dynamic ingest quotas** sourced from Core (OQ6), **budget spend read-back** (OQ2), **Fleet adoption of `QueryErrorRate`** (OQ3), **Console deep links** (OQ4), **invoice import** (OQ5), **tail sampling** (OQ7), **ClickHouse scaling store** (OQ8), and **multi-currency conversion** (OQ9).
- **Cosign/SBOM verification** for released images (still recorded, not shipped).

Sections below describe the full design; where the implementation differs, this section is the truth. The platform docs must not attribute eval scorecards or grading to Lens: those are Studio features. Lens has no scorecard feature; `QueryReconciliation` returns agent-span vs gateway-metered deltas only (§2.2, §6.3).

---

## 1. Purpose

Lens (`weftplane-lens`) is the platform's **telemetry plane**. Per the platform design (§6.1) it owns: OTel ingestion, the trace/tool-call/token/cost store (§4), and the query API (**C9** — agent telemetry semantic conventions + Lens query API). It is the data plane behind the Console's observability dashboards (via Core's proxy) and the CLI's observability views.

This document additionally owns the platform-wide **agent telemetry semantic conventions** (platform §8): the span set `agent.run`, `llm.call`, `tool.call`, `agent.handoff`, and the redaction/retention spec for telemetry at rest (the storage side; the Gateway owns enforcement at emission).

Boundary of responsibility, fixed by the platform design §5.2 (source-of-truth split):

| State class | Truth |
|---|---|
| Desired state | Kubernetes CRDs (`agents.weftplane.io`) — not Lens |
| Catalog / governance / audit | Postgres — Core (`iam`+`events`) and Gate (`gate`) schemas; **never Lens** (§7.6) |
| Telemetry (traces, token usage, costs, deploy-event telemetry) | The Lens-owned store — **Lens is the sole writer** |

Lens consumes `io.weftplane.*` CloudEvents from Core for deploy/usage context through the internal `IngestDeployEvents` client-streaming RPC with a persisted cursor (§3.3); the Core-side sender remains open under OQ1. Lens never serves policy, budget, or enforcement decisions (§7.6). Its SLO obligations: ingest lag p95 < 10 s (the platform design §11; the latency series is still deferred), per-pod ingest quotas with RFC 9457 `429` / gRPC `RESOURCE_EXHAUSTED` and `Retry-After` on rejection (§7.5, implemented).

## 2. Goals and Non-Goals

### 2.1 Goals

| # | Goal |
|---|---|
| 1 | Ingest OTel telemetry (OTLP) from agent runtimes and Gateway proxy-side metering with p95 ingest lag < 10 s (the platform design §11). |
| 2 | Guarantee cost data even for non-instrumented agents: the Gateway-metered fallback path produces attribution records in the same store and schema. |
| 3 | Attribute token spend per workspace → project → release digest → day, reconcilable against provider-reported usage within 5% (§6.3). |
| 4 | Deny-by-default query authorization with artifact-visibility-style telemetry scoping: workspace/project scoping on every read (§7.3). |
| 5 | Redact credentials unconditionally and store prompt/completion bodies only under workspace opt-in, redacted, with per-workspace retention limits (§7.2 — this doc owns the storage-side spec). |
| 6 | Enforce per-workspace/cluster ingest quotas; drop-with-metric on excess rather than exhausting disk (§7.5). |
| 7 | Publish the versioned ingestion schema (v1) as a testable contract fixture package so the Gateway (C8) and runtime authors can verify conformance. |
| 8 | Operate in every topology T0–T3 including air-gapped, with zero external egress. |

### 2.2 Non-Goals

| # | Non-goal | Reason |
|---|---|---|
| 1 | Durable audit storage. `wftctl audit` and `/v1/audit` read Core's `events.audit_log` (C1) and Gate's decision chain (C6) — never Lens (§7.6). | Audit demands hash chains + external anchors; the telemetry store is the wrong tool. |
| 2 | Policy decisions, budget enforcement, or serving enforcement-path reads (spend-to-date lookups for Gateway budgeting). | Gate/Gateway own runtime enforcement; Lens is post-hoc analytics (§7.6). |
| 3 | Emitting `io.weftplane.*` events. Core owns the event hub (C11); hub-and-spoke (the platform design §6.3) forbids spoke→Core calls. Lens exposes API state (e.g., purge status) that Core turns into events. | Layering. |
| 4 | Log storage/streaming. `wftctl logs` is Core's LogSource (the Core design §5.7) — pod logs never pass through Lens. | Overlap with traces is incidental, not a store. |
| 5 | Metric scraping/long-term Prometheus storage. Standard K8s/Go runtime metrics stay in each service's `/metrics`. | The platform telemetry scope is agent telemetry. |
| 6 | Console UI. Lens serves data via Core proxy only. | C9 consumers. |
| 7 | Model/host provider keys or any secret material. Lens has no secret reads (`secrets: none`, §7.7). | Provider-key custody is the Gateway's. |
| 8 | Eval scorecards, grading, eval-run scoring, or eval-set storage. Lens stores traces/usage/cost telemetry and `QueryReconciliation` reports agent-span vs gateway-metered deltas only (§6.3). | Eval scorecards are a Studio feature and a different data class/owner; Lens must not be described as a scorecard backend. |

## 3. Architecture

### 3.1 Internal decomposition

The design decomposes Lens into an ingest tier, the store, and the query tier:

```
 workload cluster (T2)                          management cluster
┌─────────────────────────────┐            ┌────────────────────────────────────────────────┐
│ agent pods (instrumented or │            │ ┌────────────────────────────────────────────┐ │
│ not) ──▶ weftplane-lens-    │ OTLP egress│ │ lens-ingest (lens binary, native OTLP)     │ │
│ collector DaemonSet         │═ 4317/4318 ▶│ │  receivers: otlp/grpc :4317, http :4318    │ │
│  · redaction processor      │  (TLS)     │ │  pipeline: auth → quota → validate →       │ │
│  · file_storage persist     │            │ │    redact → stamp → write-through          │ │
│    queue (disk watermark)   │            │ └──────┬─────────────────────────────────────┘ │
│  T1/T0: agents dial         │            │        │ INSERT                                │
│  lens-ingest directly       │            │ ┌──────▼──────────────┐                        │
└─────────────────────────────┘            │ │  telemetry store    │◀── lens_reader (SELECT │
                                           │ │  (Postgres, §4)     │    only, default OFF)  │
   Core ──proxy (§5.5)────────────────────▶│ └─────────────────────┘                        │
                                           │ ┌────────────────────────────────────────────┐ │
   sa/fleet ──error-rate only─────────────▶│ │ lens-api (same binary, 9443)                │ │
                                           │ │  · query API (C9, §5.4)                    │ │
                                           │ │  · ingest events (io.weftplane.* stream)   │ │
                                           │ │  · price book + purge/retention jobs       │ │
                                           │ └────────────────────────────────────────────┘ │
                                           └────────────────────────────────────────────────┘
```

Lens ships as **one binary with native OTLP receivers**: usage-v1 + OTLP/HTTP share the 4318 listener, OTLP/gRPC serves 4317 (when OTLP bindings are configured), the C9 query API serves 9443 (when query tokens are configured), and ops serves 8081. With no OTLP bindings the OTLP surface is disabled — the `/v1/traces` route is not mounted and the 4317 listener never opens (no OTLP ports), while usage-v1 and ops stay up; `lens up` logs only the listeners actually started. The optional `weftplane-lens-collector` user-cluster DaemonSet is a separate Helm chart in this repo (T2/T3), using the upstream OpenTelemetry Collector Contrib distribution for edge redaction and a `file_storage` queue (default `emptyDir`, `hostPath` opt-in; digest-pinned images); Lens's first-party pipeline (auth → quota → validate → redact → stamp → write-through) stays in the `lens` binary. Postgres is the only mandatory infrastructure dependency.

| Component | Responsibility | Notes |
|---|---|---|
| `lens-ingest` | OTLP termination, per-source auth, quota gate (§7.5), schema validation (§5.1), redaction/body opt-in (§7.2), batching, aggregate metering conversion, store writes | Implemented natively in the `lens` binary; horizontally scalable with per-pod token-bucket quotas. |
| `lens-api` | C9 query API (§5.4), deploy-event stream `IngestDeployEvents` (§3.3), price-book admin, purge/retention jobs, workspace telemetry-settings cache, reconciliation views | Implemented in the same binary (query listener gated on query tokens); the internal identity class is method-restricted (§5.4). |
| `weftplane-lens-collector` | User-cluster DaemonSet (T2+): edge redaction, file queue (`emptyDir` by default; `hostPath` opt-in), OTLP/HTTP egress to `lens-ingest` | Charts shipped under `charts/weftplane-lens-collector`; outbound-only, no Kubernetes API access. T0/T1 omit it: agents dial `lens-ingest` directly. |
| Store | Spans, token usage (per-request + aggregates), deploy events, opt-in span bodies, price book, purge ledger, event cursors, ingest credential records | Postgres (`lens` schema with `lens_writer`/`lens_reader` roles); the §4.2 ClickHouse sketch is the recorded scaling path (OQ8). |

### 3.2 Deployment modes and data paths

Mapping to the topology set (the platform design §7) and request paths (§6.2):

| Topology | Ingest path | Store | Collector DaemonSet |
|---|---|---|---|
| T0 — Local | agent pods → `lens-ingest` in-cluster | embedded store | none |
| T1 — Single cluster | as T0 | in-cluster store | optional for non-`wp-*` namespaces |
| T2 — Mgmt + workload | agent → local collector DaemonSet → egress OTLP → `lens-ingest` | management cluster | yes (`weftplane-lens-collector`) |
| T3 — Split data plane | as T2 | externalized store (managed or replicated) | yes |

- **Data path (§6.2.3):** telemetry is agent/collector → `lens-ingest`; it never traverses Core (Core "meters nothing, sees nothing" — the Core design §3.4).
- **Control path (§6.2.1):** human reads are Console/CLI → Core (C1 proxy routes, §5.5) → `lens-api` (§5.4).
- **Egress-only rule:** the T2 collector is outbound-only from the workload cluster, consistent with the trust-boundary rule (the platform design §4); it authenticates with a per-cluster ingest token (§7.1) and its payload is redacted at the edge.

### 3.3 Event consumption from Core

Lens consumes `io.weftplane.*` CloudEvents emitted by Core (the Core design §5.6, C11) for deploy/usage context: `release.created`, `release.reconciled`, `release.failed`, `artifact.published`, `agent.connected`, `agent.disconnected`. Transport: an internal **ConnectRPC client-streaming RPC `IngestDeployEvents` on Lens's 9443 listener** — Core is the client and streams envelopes to Lens, so hub-and-spoke (the platform design §6.3) is preserved and Lens makes no spoke→Core call. Lens neither polls Core's Postgres `events` table nor registers a webhook subscription. Semantics: at-least-once, per-type ordered by event time, with a Lens-held cursor in `lens.event_cursors`; on reconnect Core replays from the cursor against its retained events and Lens ignores duplicates by `event_id`. Lens is a *consumer*, never a store of record for events: rows land in `lens.deploy_events` as operational telemetry (§7.6).

The transport is implemented: the internal-class (`class=internal`) `IngestDeployEvents` RPC validates each envelope (UUID event id, non-empty type/workspace, digest shape, event time, JSON object `data` — `null`, arrays, and other non-object values are rejected as `invalid_data`), applies the §7.2 redaction ruleset, runs the credential leak guard (scanning JSON string keys/values, not numeric literals), inserts idempotently on `event_id`, and returns counts plus the cursor. Every envelope's workspace/project scope is re-validated against the principal before the skipped-major freeze check, so a frozen stream cannot bypass authorization. Envelopes with a malformed or missing workspace id are denied with scope-denied unless the principal holds `platform` scope, and only authorized envelopes can advance the cursor. The cursor advances for accepted, duplicate, and rejected envelopes — including rejected envelopes whose event id is not a valid UUID (the cursor column is text; migration 006 converts the existing column) — but freezes when an unsupported major is skipped so that version can be back-filled after a Lens upgrade. The Core-side sender that opens the stream (OQ1) is owned by Core and outside this repository; the query listener must be enabled (`LENS_QUERY_TOKENS` + `LENS_CURSOR_KEY`) for the internal class to reach it.

**Schema-version handling (`wefteventversion`).** Every consumed envelope carries the CloudEvents extension attribute `wefteventversion` (integer, major-only) mirrored in `dataschema` (`https://weftplane.io/schemas/events/{type}/{version}.json`). Rules:

1. Lens pins accepted majors per event type; the current schema accepts major **1** only.
2. Unknown major → the payload is **not parsed or stored**; a `lens_event_schema_skipped_total{type, version}` counter increments and the envelope id is retained in memory until the next accepted version advances the cursor. Because Core retains events in Postgres, a skipped version is back-fillable after a Lens upgrade (replay tool re-reads from the cursor snapshot) — no data is silently lost, only deferred.
3. Payload validation against the published `dataschema` JSON Schema; invalid payloads of an accepted major are dropped with `lens_event_invalid_total` (never fail the stream).

## 4. Data model

### 4.1 Store, roles, and single-writer discipline

The telemetry store is Lens-owned (platform §5.2 assigns "traces, token usage, costs" to Lens ingest as sole writer). The **single-writer principle** is enforced at three layers:

1. **DB roles.** `lens_writer` — INSERT (+ schema DDL during migrations) held **only** by Lens components; `lens_reader` — SELECT-only, disabled by default (§7.4); no other component's credentials can write the schema. Core/Gate/Registry roles have no Lens grants, and Lens has no grants outside `lens`.
2. **NetworkPolicy** (default-deny, the platform design): only Lens pods may dial the store's port range (§7.4).
3. **API surface.** All supported reads go through the C9 query API (§5.4); the `lens_reader` SQL role is an escape hatch, not an interface (§5.5).

The role split is implemented in `internal/store/schema/005_roles.sql`: the migration creates NOLOGIN `lens_writer` (USAGE/CREATE on schema `lens`, table/sequence DML plus default privileges for future tables; `SELECT`-only on the non-updatable `token_usage` view) and `lens_reader` (SELECT on `usage_records`, `spans`, `price_book`, `deploy_events`, `purge_ledger`, `event_cursors`, and the `token_usage` view; explicitly excluded from `span_bodies`, `ingest_credentials`, and `schema_migrations`). Migration 007 re-applies the writer's `token_usage` DML revoke so existing installs converge. Because 005 issues `CREATE ROLE`, a non-superuser migration DSN needs `CREATEROLE`, or a superuser pre-creates `lens_writer`/`lens_reader` (`CREATE ROLE ... NOLOGIN`) before first boot; both paths are documented in `chart/README.md` and `README.md`. Lens's DSN owns/migrates the schema or is granted membership in `lens_writer`; `lens_reader` is disabled by default and requires an operator to grant LOGIN/membership, which is logged. The chart also renders a default-deny NetworkPolicy allowing ingest (4318/4317; optional `networkPolicy.ingress.from`), ops (8081; optional `opsFrom`), query (9443; same-namespace pods by default via `querySameNamespace`, plus explicit `queryFrom` peers, and no 9443 rule at all when both are empty/false), cluster DNS, and the Postgres port (optional DB CIDR pin).

UUIDs are UUIDv7 (time-ordered, matching the Core design §4 convention). Hot filter columns (`model`, `provider`, `release_digest`, …) are materialized as real columns; free-form OTel attributes stay JSON-encoded strings (columnar extraction via materialized columns where a filter is hot).

### 4.2 Store DDL

The ClickHouse sketch below is the recorded scaling path (OQ8); **the implementation ships Postgres** with the equivalent tables (`usage_records` including aggregate columns, `spans`, `price_book`, `deploy_events`, `span_bodies`, `ingest_credentials`, `purge_ledger`, `event_cursors`) plus the unified `token_usage` view (§5.3), in `internal/store/schema/` as embedded expand-only migrations (`001_init` through `008_token_usage_workspace_partition`).

```sql
create table lens.traces
(
    ts datetime64(3, 'UTC'),
    ingest_ts datetime64(3, 'UTC'),
    trace_id fixedstring(32),
    span_id fixedstring(16),
    parent_span_id fixedstring(16),
    name lowcardinality string,               -- agent.run | llm.call | tool.call | agent.handoff
    span_kind int8,
    status_code int8,
    status_message string,
    duration_ns uint64,
    workspace_id uuid,
    project_id uuid,
    release_digest string,                    -- sha256:… pin (§5.1 rule 1)
    release_ref string,                       -- {namespace}/{name}
    cluster string,
    provider lowcardinality string,
    model string,
    error_type lowcardinality string,
    attributes string,                        -- JSON-encoded span attributes
    resource_attributes string,
    events string,
    links string,
    schema_version int32,                     -- weftplane.ingest schema major (§5.1)
    index (trace_id) type bloom_filter granularity 4
)
engine = merge_tree
partition by to_yyyymm(ts)
order by (workspace_id, release_digest, ts, trace_id, span_id)
ttl ts + interval 30 day
settings index_granularity = 8192;

create table lens.token_usage
(
    event_time datetime64(3, 'UTC'),
    ingest_ts datetime64(3, 'UTC'),
    workspace_id uuid,
    project_id uuid,
    release_digest string,
    release_ref string,
    cluster string,
    provider lowcardinality string,
    model string,
    input_tokens uint64,
    output_tokens uint64,
    cached_tokens uint64,
    token_source lowcardinality string,       -- provider_reported | estimated
    cost_micros uint64,
    currency fixedstring(3),
    cost_basis lowcardinality string,         -- price_book | gateway_computed | provider_reported | unpriced
    price_book_id string,
    source lowcardinality string,             -- agent_span | gateway_meter | invoice (§5.3 precedence)
    dedup_key string,                         -- request_id when present else {trace_id}:{span_id}
    request_id string,                        -- X-Request-Id correlation
    trace_id fixedstring(32),
    schema_version int32,
    index (dedup_key) type bloom_filter granularity 3
)
engine = merge_tree
partition by to_yyyymm(event_time)
order by (workspace_id, project_id, release_digest, event_time, dedup_key)
ttl event_time + interval 13 month
settings index_granularity = 8192;

create table lens.cost_rollup
(
    day date,
    workspace_id uuid,
    project_id uuid,
    release_digest string,
    provider lowcardinality string,
    model string,
    input_tokens uint64,
    output_tokens uint64,
    cached_tokens uint64,
    cost_micros uint64,
    currency fixedstring(3),
    records uint64
)
engine = SummingMergeTree
order by (workspace_id, project_id, release_digest, provider, model, day)
ttl day + interval 25 month;

create materialized view lens.cost_rollup_mv to lens.cost_rollup as
select
    toDate(event_time) as day,
    workspace_id, project_id, release_digest, provider, model,
    sum(input_tokens) as input_tokens, sum(output_tokens) as output_tokens,
    sum(cached_tokens) as cached_tokens, sum(cost_micros) as cost_micros,
    max(currency) as currency, count() as records
from lens.token_usage
group by day, workspace_id, project_id, release_digest, provider, model;

create table lens.deploy_events
(
    event_time datetime64(3, 'UTC'),
    ingest_ts datetime64(3, 'UTC'),
    event_id uuid,
    type lowcardinality string,               -- io.weftplane.release.reconciled … (§3.3 set)
    wefteventversion int32,                   -- envelope discriminator
    workspace_id uuid,
    project_id uuid,
    release_ref string,
    release_digest string,
    cluster string,
    data string                               -- JSON payload, redaction rules of §7.2 applied
)
engine = merge_tree
partition by to_yyyymm(event_time)
order by (workspace_id, release_ref, event_time)
ttl event_time + interval 90 day
settings index_granularity = 8192;

create table lens.span_bodies                -- opt-in only (§7.2); workspace-tier retention
(
    ts datetime64(3, 'UTC'),
    trace_id fixedstring(32),
    span_id fixedstring(16),
    workspace_id uuid,
    kind lowcardinality string,               -- prompt | completion | tool_input | tool_output
    body_redacted string,                     -- never raw; redacted + size-capped
    redaction_ruleset int32,
    char_count uint32,
    truncated bool,
    retention_days uint16                     -- workspace tier bound; drives row-level TTL
)
engine = merge_tree
partition by to_yyyymm(ts)
order by (workspace_id, trace_id, ts)
ttl ts + toIntervalDay(retention_days)
settings index_granularity = 8192;

create table lens.price_book
(
    price_book_id uuid,
    provider lowcardinality string,
    model string,
    unit lowcardinality string,               -- input_token | output_token | request
    micros_per_unit uint64,
    currency fixedstring(3),
    valid_from datetime64(3, 'UTC'),
    valid_to datetime64(3, 'UTC'),            -- infinity = current entry (§5.6)
    created_by uuid,
    created_at datetime64(3, 'UTC')
)
engine = merge_tree
order by (provider, model, unit, valid_from);

create table lens.purge_ledger
(
    purge_id uuid,
    workspace_id uuid,
    requested_by uuid,                        -- Core principal id (§5.7)
    requested_at datetime64(3, 'UTC'),
    scope string,                             -- JSON: workspace/project/release_digest/trace_ids/time range
    status lowcardinality string,             -- pending | running | completed | failed
    rows_deleted string,                      -- JSON per-table counts
    completed_at datetime64(3, 'UTC')
)
engine = merge_tree
order by (workspace_id, requested_at)
ttl requested_at + interval 25 month;
```

`lens.ingest_credentials` (§7.1) is a small Lens-owned table storing SHA-256 token hashes plus cluster label, workspace id, creation and revocation timestamps; the static-token model remains the runtime path, and the table is reserved for the deferred mint/rotate/revoke API.

### 4.3 Retention tiers and TTL

Retention is implemented by a background job in the `lens` binary (`LENS_RETENTION_INTERVAL`, default 1 h) that deletes expired rows in bounded `ctid` batches (5 000) table by table and increments `lens_retention_deleted_rows_total{table}`. Thresholds are configurable via chart values/`LENS_RETENTION_*` (0 disables a table's pass):

| Data | Default TTL | Workspace tier |
|---|---|---|
| `lens.spans` | 30 days (`retention.spansDays`) | fixed per install |
| `lens.span_bodies` | per-row `retention_days` (7 default) | per-workspace tier 7/14/30 days, **max 30**; stored only when the workspace opts in (§7.2); body TTL is always applied |
| `lens.usage_records` (both per-request and aggregate rows) | 13 months (`retention.usageMonths`) | fixed |
| `lens.deploy_events` | 90 days (`retention.deployEventsDays`) | fixed |
| `lens.purge_ledger` | 25 months (`retention.purgeLedgerMonths`) | — |
| `lens.price_book` | none (effective-dated) | — |
| `lens.ingest_credentials` / `lens.event_cursors` | none | — |

The ClickHouse `cost_rollup` 25-month tier stays in the scaling blueprint (OQ8); Postgres cost rollups are computed by query over `token_usage`.

Workspace tiers are read from the workspace's telemetry settings via a cached snapshot with a 60 s staleness bound (`settings.Cache`). Core pushes entries through the internal-class `PutWorkspaceTelemetrySettings` RPC; those pushed entries expire after 60 s and fail closed (bodies off, 7-day default tier) until refreshed. The chart can also seed entries through `LENS_WORKSPACE_SETTINGS` / `workspaceSettings` (the Core sender is OQ1); env-seeded entries are marked static and do not expire unless overridden by a pushed snapshot. If a pushed snapshot is stale beyond 60 s or no entry exists, body storage **fails closed**: `store_bodies` is treated as false (no `span_bodies` rows written, 7-day default tier reported) and a `lens_settings_stale_total` counter increments until refresh. GDPR-style deletion is orthogonal and handled by the purge flow (§5.7).

## 5. Interfaces and APIs (C9)

### 5.1 Ingestion contract: the versioned attribute schema

**C9 semantic conventions.** Lens owns the agent span set (platform §8): `agent.run`, `llm.call` (model, provider, tokens in/out, cost), `tool.call` (mcp server, tool, duration, error), `agent.handoff`. Span names are normative; OTel `gen_ai.*` attribute names are used where they exist (provider, model, usage), with `weftplane.*` attributes for platform identity and cost.

**The versioned ingestion schema.** The metering attribute set Lens requires is published as a versioned contract — **ingestion schema v1**. Producers stamp `weftplane.ingest.schema_version = 1` on each span; unknown majors are **dropped with a metric** (`lens_ingest_schema_rejected_total{version}`) and reported via `partial_success`, never a retryable transport error — additive evolution within a major, breaking changes bump the major (same policy as C11). The Gateway's usage records carry the parallel frozen contract `usage_schema_version = 1` (§5.2).

Required attributes per **`llm.call`** record (span or Gateway metering record — the *consumer side* of the metering contract; **the producer-side binding — how the Gateway emits/stamps these on proxied calls — is owned by the Gateway design (C8)**):

| Attribute | Type | Notes |
|---|---|---|
| `weftplane.ingest.schema_version` | int | **1** in the current schema |
| `weftplane.release.digest` | string | `sha256:[a-f0-9]{64}` — the digest pin |
| `weftplane.workspace` | string | workspace identity comes from the authenticated ingest binding (§7.1); a wire claim is not trusted |
| `weftplane.project_id` | UUID | optional project attribution; when present it must be a UUID (wrong shape drops the span) |
| `weftplane.cluster` | string | stamped server-side from ingest identity (§7.1) — client claims ignored |
| `gen_ai.system` | string | provider (`anthropic`, `openai`, …), required on `llm.call` and aggregate metering records |
| `gen_ai.request.model` | string | model id, required on `llm.call` and aggregate metering records |
| `gen_ai.usage.input_tokens` / `gen_ai.usage.output_tokens` | int | required and non-negative on metering records; `token_source` says provider-reported vs estimated |
| `weftplane.cost.amount_micros` + `weftplane.cost.currency` | int + ISO-4217 | optional producer-carried cost; when absent, ingest resolves the effective price-book entry or leaves the row unpriced |
| event time | — | span end time (OTel `endTime`); Lens records `ingest_ts` separately and never substitutes server time |
| `weftplane.request_id` | string | X-Request-Id correlation (the Gateway propagates it); optional |

Optional: `gen_ai.usage.cache_read_tokens`, `gen_ai.usage.cache_write_tokens`, `gen_ai.response.finish_reason`, `weftplane.release` (reference string), `weftplane.agent.name`, `k8s.namespace.name`, `weftplane.gateway.lease_id`, `error.type`. Validation on ingest: a missing/invalid required attribute drops the span with a per-span reason, counted in `lens_ingest_spans_rejected_total{reason}` and reported via `partial_success` (never a retryable failure — the emitter's retry would poison-loop on a malformed span); unknown optional attributes are retained under the JSON attributes map. Implemented bounds: span IDs and timing are required, schema major must be 1, release digest must match the `sha256:` shape, a request/resource attribute payload is capped at 32 KiB (deterministic truncation with a `weftplane.truncated` marker), at most 10 000 spans are accepted per export, and usage-v1 batches are capped at 4 MiB / 10 000 records (§7.5).

The same schema governs `tool.call`/`agent.run` spans with the metering subset (identity + timing) mandatory and the token/cost subset absent. Fixture packages (golden valid/invalid records) are published from this repo for the Gateway's and runtimes' CI — the cross-repo contract gate.

### 5.2 Fallback metering path (Gateway-metered)

Two producers emit metering data (platform §8):

1. **Agent spans (primary):** instrumented runtimes emit `llm.call`/`tool.call` spans; the Gateway injects the §5.1 attributes even for non-instrumented agents — this **proxy-side metering is the fallback path that guarantees cost data** and the *fallback source of truth* for token counts (platform R4).
2. **Gateway-metered aggregates (volume escape hatch):** where per-span emission is too hot, the Gateway emits an OTLP metering span marked `weftplane.ingest.aggregate = true` (or integer `1`) carrying `weftplane.ingest.bucket_start` (RFC 3339 string or Unix seconds/nanoseconds), `weftplane.ingest.window_seconds` (must be `60`), `weftplane.ingest.request_count` (>= 0), `gen_ai.system`, `gen_ai.request.model`, token sums (`gen_ai.usage.input_tokens`/`output_tokens`, optional `cache_read_tokens`/`cache_write_tokens`), and optional `weftplane.ingest.token_source` (`estimated` default, or `provider-reported`/`provider_reported`), project/release namespace/name, and cost attributes (`weftplane.cost.amount_micros` + `weftplane.cost.currency`, optional `weftplane.cost.price_table_version`). Lens converts it to a `usage_records` row with `aggregate=true`, `aggregate_requests`, and `aggregate_key = {bucket_start}:{release_digest}:{model}:agg`; it is never stored as a span or trace row. Invalid aggregate fields reject the record with a per-span reason (`invalid_aggregate_window`, `invalid_aggregate_requests`, `invalid_usage_source`, `invalid_cost`, etc.).

Rules: per-request records are preferred and are the only form that participates in trace correlation; aggregates land in the usage store with the `aggregate_key` dedup key (unique per workspace) and never collide with per-request dedup keys. The `token_usage` view exposes `aggregate` and `requests` so rollups and reconciliation can distinguish them. Producer-side emission mechanics (span creation vs log-record vs metrics; attribute stamping on proxied calls) are the Gateway design's (C8); this doc fixes only what Lens requires and accepts.

**usage-v1 records.** The Gateway's metering payload — one JSON record per provider attempt, MCP tool call, or A2A hop — is the frozen producer contract (`api/schemas/usage-v1.json`, vendored here and pinned by `api/fixtures/`): required identity fields (`workspace_id`, `release{cluster,namespace,name,digest}` with a `sha256:` digest), the class-conditional provider set (`model` ⇒ `anthropic|openai|azure-openai`; `mcp` ⇒ `mcp`; `a2a` ⇒ `a2a`), required non-negative `tokens_in`/`tokens_out`, and `usage_source` ∈ `provider-reported|estimated`. Records arrive as a bare JSON array with bearer auth; the ack is write-through (§5.3), and the batch is charged atomically to the ingest quota limiter (§7.5).

### 5.3 Dedup and precedence

When both an agent span and a Gateway metering record describe the same provider call, the usage store must not double-count. The unified `token_usage` view covers both sources and includes aggregate rows:

- **Usage records** dedup on the SHA-256 canonical-record hash at write time (unique index + insert-if-absent), so a crash-window redelivery is a no-op. Aggregate rows use `sha256("aggregate:" + workspace_id + ":" + aggregate_key)` and a partial unique index on `(workspace_id, aggregate_key)`, so identical bucket keys in different workspaces never collide on the global canonical hash; their view dedup key is the `aggregate_key` itself.
- **Cross-source** records dedup at query time on the matching key: `request_id` when present (the Gateway propagates `X-Request-Id` onto proxied calls), else the `{trace_id}:{span_id}` pair propagated through the Gateway. Empty request ids route to per-row fallback keys so they never collapse into one winner. Aggregate rows never enter per-request trace correlation.
- **Precedence** picks the winner per key — provider-reported usage records over estimated records and `llm.call` spans, ties broken by ingest time. Aggregate rows use their own key space and the `token_usage` view partitions dedup by `(workspace_id, dedup_key)` so the same bucket key across workspaces yields independent winners. The loser rows stay stored (audit of estimation quality) but are excluded from the winning projection; cost rollups count the winner only.

Rationale: the Gateway observes the provider's response body, so its token counts are provider-observed; agent instrumentation may estimate. The reconciliation view (§6.3) is where the 5% criterion is measured. Invoice import remains deferred (OQ5).

### 5.4 Query API

C9's query API is served on 9443 (ConnectRPC). The table gives each method with the REST-shaped projection consumers see through Core's proxy (§5.5); the ConnectRPC shapes are identical field-for-field. All methods are deny-by-default (§7.3); every response carries `X-Request-Id` and `traceparent` (echoed or minted; a malformed inbound value is replaced, never echoed).

| Method (C9) | REST projection (via Core) | Caller / scope | Purpose |
|---|---|---|---|
| `QueryTraces` | `GET /v1/workspaces/{ws}/lens/traces` | human, `telemetry.read` | Filter spans: time range, `release_digest`, `release_ref`, name, `status_code`, model; cursor pagination |
| `GetTrace` | `GET /v1/workspaces/{ws}/lens/traces/{traceId}` | human, `telemetry.read` | Full span tree; bodies only per §7.2 opt-in |
| `QueryTokenUsage` | `GET /v1/workspaces/{ws}/lens/usage` | human, `telemetry.read` | Deduped token records; group-by `project`/`release`/`day`/`model` |
| `QueryCostRollup` | `GET /v1/workspaces/{ws}/lens/cost` | human, `telemetry.read` | Attribution rollups: workspace → project → release digest → day (§6.3) |
| `QueryDeployEvents` | `GET /v1/workspaces/{ws}/lens/deployments/{ns}/{name}/events` | human, `telemetry.read` | Release telemetry timeline (from §3.3) |
| `QueryErrorRate` | internal only (no REST proxy) | internal class | Error-rate time series per release/cluster — Fleet rollout abort (platform §10) |
| `QueryReconciliation` | `GET /v1/workspaces/{ws}/lens/reconciliation` | human, `telemetry.read` | Agent-span vs gateway-metered deltas per release (5% criterion) |
| `PutPriceEntry` / `ListPriceEntries` | `POST/GET /v1/lens/price_book` | platform admin (§5.6) | Price-book management |
| `RequestPurge` / `GetPurgeStatus` | `POST /v1/workspaces/{ws}/lens/purge`, `GET …/purges/{id}` | `telemetry.admin` or `platform` scope plus workspace/project containment (§5.7) | GDPR-style delete |
| `IngestDeployEvents` (client-streaming) | internal only (no REST proxy) | internal class | Core deploy-event envelope stream (§3.3) |
| `PutWorkspaceTelemetrySettings` | internal only (no REST proxy) | internal class | Push workspace `store_bodies`/retention-tier snapshot (§4.3) |

All methods above are implemented on the 9443 ConnectRPC listener. `GetTrace` accepts a 32-hex trace id (the OTLP 16-byte id) or the legacy uuid shape; OTLP/JSON ingest decodes `traceId`/`spanId`/`parentSpanId` hex strings as hex per the OTLP/JSON spec. `QueryReconciliation` returns only agent-span vs gateway-metered per-release deltas; Lens has no eval-scorecard, grading, or eval-set endpoint (§2.2).

Query guards (implemented): default page size 100 / max 1000, max 50 000 rows per query, 30 s server timeout, 10 concurrent queries per workspace (per pod), and an 8 MiB per-request result cap; cursors are opaque, HMAC-bound to the request's filters, and time-bounded (24 h). Over the budget, the query surface returns **429** (`telemetry-query-budget-exceeded`, with the exceeded dimension in the detail — `concurrent_queries_per_workspace` or `result_bytes`); scope denial is **403** (`telemetry-scope-denied`, byte-identical regardless of target state — §7.3); an unknown trace/purge is 404; the store being down is 503. On the ingest side the problem types are `telemetry-quota-exceeded` (**429**, with `Retry-After`; quota gate §7.5), `telemetry-schema-rejected` (**422**, whole-body malformed JSON), `telemetry-unsupported-media-type` (**415**, non-array envelope), and `telemetry-schema-rejected` (**413**, over the 4 MiB body or 10 000-record batch bounds); per-record violations are not transport errors — they ride the 202 ack's `rejected` list (§5.2). RFC 9457 `application/problem+json` is the error shape on the REST projections and on the OTLP/HTTP 429 quota response; OTLP/gRPC uses `RESOURCE_EXHAUSTED` with a `retry-after` trailer.

### 5.5 Core proxy surface (Console and CLI access)

Console never calls Lens directly — Lens queries are proxied by Core. CLI observability verbs traverse the same proxy (the CLI is not a direct C9 consumer). The proxy routes Core adds to C1:

- `GET /v1/workspaces/{workspace}/lens/traces[?...]` and `…/lens/traces/{traceId}`
- `GET /v1/workspaces/{workspace}/lens/usage[?groupBy=…]`
- `GET /v1/workspaces/{workspace}/lens/cost[?groupBy=project|release|day]`
- `GET /v1/workspaces/{workspace}/lens/deployments/{namespace}/{name}/events`
- `GET /v1/workspaces/{workspace}/lens/reconciliation[?]`
- `POST /v1/workspaces/{workspace}/lens/purge` · `GET /v1/workspaces/{workspace}/lens/purges/{id}`
- `POST /v1/lens/price_book` · `GET /v1/lens/price_book` (platform admin)

The Lens-side direct ConnectRPC surface of §5.4 (including deploy events, price book, purge, event stream, and settings push) is implemented; the Core proxy routes and proxy-side auth/audit remain Core's to expose under OQ1. Lens exposes no eval-scorecard route or feature; any platform documentation that attributes scorecards to Lens must be reconciled to Studio (Lens returns reconciliation deltas only).

**CLI views boundary.** `wftctl audit` reads **Core's audit API** (`GET /v1/audit`, C1 — Core/Gate-owned chains). It is *not* a Lens view; Lens stores no audit records (§7.6). `wftctl dashboard` operates in two modes: **terminal mode** renders cost/usage tables from the proxied Lens endpoints above; **link mode** (`--link`) requests a short-lived, workspace-scoped deep link that opens the corresponding Console Lens dashboard. No telemetry data flows through the CLI in link mode.

Core asserts the caller's RBAC and forwards the principal's scope set; Lens re-validates scope containment server-side (§7.3) and never honors client-supplied workspace/project filters outside the asserted scopes.

### 5.6 Price-book management API

The price book is Lens-owned state (§4.2): per `(provider, model, unit)` pricing with **effective dating** — a new entry supersedes by writing `valid_to` on the prior current row and inserting a new row with `valid_from = effective`; cost is never rewritten retroactively.

- **Lookup at ingest:** when a producer does not carry `cost_micros`, Lens resolves the entry effective at the record's event time (`valid_from ≤ event_time < valid_to`); if none, the row stays unpriced (`cost_micros = 0`/null semantics) — records are never dropped for lack of price. A backfill re-pricing job is deferred; pricing is not rewritten retroactively.
- **Currency:** USD at v1.0.0 (ISO-4217); the schema carries currency per entry and per usage row so multi-currency is additive (§11 OQ9). Currency defaults to USD and must be a 3-letter uppercase code when supplied; entries for the same provider/model must use one currency.
- **Units:** `input_token`, `output_token`, `request`; `micros_per_unit` is integer micros to avoid float money. For aggregate rows, the resolved `request` charge is multiplied by `max(1, aggregate_requests)`; token units apply to the summed token counts as usual.
- **Management API:** `PutPriceEntry` (platform-admin scope) validates required provider/model/unit, monotonic `valid_from`, non-overlapping effective intervals per key, currency consistency, and rejects `valid_to ≤ valid_from`; a new entry supersedes the prior infinity row under a per-key advisory lock. `ListPriceEntries` supports as-of queries and keyset pagination. Price-book changes are audited by Core as part of the proxied request once Core exposes the route (OQ1); direct internal calls are scope-checked by Lens.
- **Seed data:** a chart-shipped seed ConfigMap is deferred; operators seed entries through `PutPriceEntry` (documented as estimates; reconciliation surfaces drift vs invoices OQ5).

The API and ingest-side price resolution are implemented (`internal/store/pricebook.go`, `internal/query/pricebook.go`, and `resolveUsagePrice` in usage insert).

### 5.7 Purge API (GDPR-style delete)

GDPR-style erasure ("right to deletion") is a first-class operation, not a manual `DELETE`:

1. **Request.** A principal holding the `telemetry.admin` capability scope (or `platform`) issues `RequestPurge`; a plain workspace-scoped token is denied. The request carries a scope — whole workspace, project, release digest, explicit trace ids (hex 32), or a time range — and the principal's workspace/project containment and project-scope rules are re-validated server-side. A `pending` row is written to `lens.purge_ledger` and a UUIDv7 `purge_id` is returned. Core's write-ahead audit ordering and proxy route remain Core-owned (OQ1); the ledger is operational corroboration only.
2. **Execute.** Asynchronously (`ExecutePurge`, 3 attempts with exponential backoff), a worker takes a per-purge session advisory lock (`lens:purge:{id}`) so concurrent replicas cannot double-run a purge, then marks the ledger `running` and increments `attempts` before parsing the scope. It runs one `REPEATABLE READ` transaction: `span_bodies` are deleted first, then `spans`, `usage_records`, and `deploy_events` unless the purge is trace-id-scoped (trace-scoped purges skip `deploy_events`, which are not trace-keyed). Deletes are batched by `ctid` (2 000 rows) under the scope predicate; the Postgres path does not use partition drops. At startup `ResumePurges` re-enqueues `pending` and `running` rows left by a crash or restart (even when the 9443 query listener is disabled); `Service.Shutdown` cancels in-flight workers with a bounded deadline, awaits them, and leaves interrupted purges `pending` with `completed_at` null.
3. **Verify.** Expected rows are counted per table inside the same transaction before deletion; a mismatch or stale scope fails the attempt, records `last_error`, and retries. Interrupted/cancelled attempts leave the purge `pending` with `completed_at` null (resumable); three non-terminal failures leave it `failed` with the scope intact (no partial-completion claim) and `completed_at` set; the ledger keeps attempts and rows_deleted.
4. **Record.** Result updates the ledger (`completed`/`failed`/`pending`, `rows_deleted` per table, `attempts`, `last_error`, `completed_at`) — an operational record, **not** audit (§7.6). `lens_purge_runs_total{status}` counts each execution outcome (`completed`, `failed`, or `pending` when interrupted). Core turns completion into the audited event and surfaces it via `/v1/audit` (C11 catalog extension owned by Core).

Bodies are the priority target: `span_bodies` rows for the scope are purged first and the ledger records per-table counts including it. Per-workspace body-scoped deletes derive the affected keys from the spans subquery for project/release/time scopes. TTL and purge compose — purge is immediate, TTL is eventual.

`RequestPurge`/`GetPurgeStatus` and the ledger/execution path are implemented (`internal/store/purge.go`, `internal/query/purge.go`); the Core proxy/audit ordering remains OQ1.

## 6. Key flows

### 6.1 Telemetry ingest

```
agent / weftplane-lens-collector      lens-ingest                       store
  │ OTLP (4317/4318, TLS)             │                                  │
  ├──────────────────────────────────▶│ 1 authn (ingest token §7.1) → cluster stamp
  │                                   │ 2 quota gate (§7.5): over quota → 429/RESOURCE_EXHAUSTED
  │                                   │   (metric, Retry-After) — never buffered to disk exhaustion
  │                                   │ 3 schema check (§5.1: required attrs, major)
  │                                   │ 4 redaction (§7.2: credentials unconditional; bodies opt-in)
  │                                   │ 5 batch
  │                                   │ 6 write-through ────────────────────────────────────▶│ visible
  │◀── export result ─────────────────┤                                                      │
                                      │ queue full / disk watermark → drop-with-metric
```

The implemented path is: bearer auth (constant-time token compare), the per-pod quota gate (§7.5, all-or-nothing per export/batch; over quota → 429 problem+json / gRPC `RESOURCE_EXHAUSTED` with `Retry-After` and a metric, no rows persisted), validation (required attributes, schema major), redaction with the full ruleset and opt-in body path, server-side stamping, aggregate metering conversion, then write-through — a 2xx from the ack means durably persisted. Invalid spans are dropped with a metric and reported via `partial_success`; rejected usage-v1 records ride the 202 ack. The optional T2 collector adds a persist-queue hop (`file_storage`) with a memory limiter; operators size the host path and alarm on free space so a Lens outage degrades buffer-first, never disk-dead, and hostile volume is bounded by the quota gate. Ingest-lag p95 latency series remain deferred (§9.3).

### 6.2 Deploy-event ingestion (release context)

```
Core (event stream, §3.3)            lens-api consumer                       store
  │ ConnectRPC server stream          │                                        │
  ├─ CloudEvent io.weftplane.* ──────▶│ 1 check wefteventversion (§3.3): major 1 or skip+metric
  │   (at-least-once, cursor)         │ 2 validate against dataschema; invalid → drop+metric
  │                                   │ 3 redact payload fields (§7.2)         │
  │                                   │ 4 INSERT lens.deploy_events ───────────▶│
  │◀─ ack (cursor advance) ───────────┤                                        │
```

Implemented: the internal-class `IngestDeployEvents` client-streaming RPC on 9443 validates envelopes, applies the redaction ruleset plus credential leak guard, inserts idempotently into `lens.deploy_events`, and persists the cursor in `lens.event_cursors` (the cursor freezes on an unsupported major so Core can replay after an upgrade). The Core-side sender is pending OQ1; the stream itself is available as soon as the query listener is configured with an internal-class token.

Deploy events give cost/trace queries their release context (which digest was live where, when) so attribution can be reconstructed for spans whose own attributes are incomplete, and give `wftctl dashboard` its timeline panel. They are telemetry, not audit (§7.6): the authoritative release record is the `AgentRelease` CR + Core/Gate audit chains.

### 6.3 Cost attribution and reconciliation

1. **Ingest** (§5.2): gateway usage-v1 records and/or agent `llm.call` spans land in the usage store with `cost_micros` carried from the producer or resolved from the effective price book (§5.6).
2. **Dedup** (§5.3): precedence provider-reported > estimated/span, ties by ingest time; rollups count the winner only.
3. **Serve** (§6.4): rollups surface via `QueryCostRollup` → Core proxy → Console dashboards and `wftctl dashboard` terminal mode.
4. **Reconcile** (`QueryReconciliation`): per release, compare gateway-metered (provider-observed) totals vs agent-span/estimated totals; report per-release deltas. This is the measurement for the platform's "*token spend attributed per release within 5% of provider-reported usage*" criterion. Invoice import is a recorded residual (§11).

Platform S4 in this shape: "Lens shows token cost per release; budget policy breach → Gate runtime decision → Gateway sheds/reroutes per policy" — Lens *displays* the breach signal; enforcement stays with Gate/Gateway (§7.6).

### 6.4 Proxied read (Console/CLI → Core → Lens)

```
Console / wftctl                    Core (C1)                     lens-api (C9)         store
  │ GET /v1/workspaces/acme/lens/cost │                             │                     │
  ├──────────────────────────────────▶│ 1 authn; RBAC: telemetry.read scope=ws acme
  │                                   │ 2 audit (read-path: sampled per design-core §7.4)
  │                                   │ 3 ConnectRPC QueryCostRollup ──▶│ 4 re-check scope containment (§7.3)
  │                                   │                                 │ 5 guard budgets (§5.4)
  │◀── JSON (X-Request-Id) ───────────┤◀────────────── scoped rows ─────┤◀────────────────────┤
```

The caller's scopes ride as a Core-asserted principal context; Lens re-validates (never trusts the *query's* workspace parameter beyond the asserted set) and returns `403 telemetry-scope-denied` on any attempt to widen. Direct internal-class calls skip Core but are identity-class-restricted to `QueryErrorRate` (§7.3).

### 6.5 Retention and purge

```
telemetry.admin/platform principal → Core   lens-api                          store
  │ POST /v1/workspaces/acme/lens/purge    │                                 │
  ├────────────────────────────────────────▶│ 0 Core: audit WA row first (§7.6 ordering)
  │                                        │ 1 validate scope → purge job (batched deletes,
  │                                        │   partition drops where cheaper; span_bodies FIRST)
  │                                        │ 2 verify counts per table ─────▶│
  │                                        │ 3 write purge ledger row        │
  │◀─ 202 {purgeId} ───────────────────────┤                                 │
  │ GET …/purges/{id} ─▶ status: running…  │                                 │
  │        Core records completion as audited event (C11 catalog, Core-owned)
```

Failure semantics: verification mismatch → retry with backoff while the row stays `pending`; shutdown/cancellation leaves it `pending` with `completed_at` null so startup resumes it; three non-terminal failures mark it `failed` with `completed_at` and page ops, leaving the scope *fully intact* (no partial-completion claims). A crash while `running` is resumable at startup via the advisory-locked resume path. TTL and purge are independent (§4.3). Implemented (`RequestPurge` async execution, `GetPurgeStatus`, `purge_ledger`, startup resume/shutdown drain, and `lens_purge_runs_total{status}`); Core's proxy route and write-ahead audit ordering remain Core-owned (OQ1).

## 7. Security considerations

### 7.1 Ingest authentication and identity

Ingest clients authenticate with **bearer ingest tokens**. Credentials are provisioned statically — the chart renders a Secret (`token`, or a `tokens` allowlist; `LENS_INGEST_TOKENS` env) and per-cluster OTLP bindings (`LENS_OTLP_BINDINGS` JSON mapping token → cluster + workspace). The recorded evolution adds a mint/rotate/revoke API surfaced via the Core proxy (`POST /v1/lens/ingest_tokens` — platform admin; carries cluster label, expiry, revocation) backed by `lens.ingest_credentials`; the table exists but the API is deferred. This keeps Lens self-contained (no dependence on the platform CA's agent identity class, which the Core design §7.3 scopes to hub methods). Comparison is constant-time over SHA-256 digests so token length leaks nothing.

Identity stamping: for OTLP, `weftplane.cluster` and the workspace are **stamped server-side from the authenticated binding** — a client-supplied cluster attribute is overwritten (spoofed cross-cluster telemetry would poison per-cluster quotas and the rollout-abort signal). The collector DaemonSet forwards agent telemetry as a pass-through with edge redaction; agent identity inside spans (`k8s.*` resource attributes) is best-effort and never privileged. The usage-v1 path carries `release.cluster` verbatim from the Gateway (post-redaction, inside the trust boundary).

**Token minimum length:** the chart requires every explicitly supplied token/secret value — `ingestToken.token`, each `ingestToken.tokens` entry, `telemetry.otlp.token`, `telemetry.query.token`, `telemetry.query.cursorKey`, legacy `cursorKey`, and each token in legacy `otlpBindings`/`queryTokens` JSON — to be at least 32 characters, failing the render otherwise; malformed legacy JSON lists also fail the render. Empty values keep the generate/reuse behavior. The Go server enforces only cursor-key >= 32 chars (`ValidateCursorKey`); ingest, OTLP binding, and query tokens are accepted at any non-empty length. Helm does not read or validate an external Secret (`ingestToken.create=false`), so the operator must supply the required keys and >= 32-character tokens; this server-side length gap is a recorded residual (hardening the server would break existing short-token deployments and tests). The `checksum/telemetry` pod annotation is computed at render time from the live Secret data and is a rollout trigger only, not tamper protection (on a fresh install no Secret exists at render time, so the first later upgrade sees the stored Secret and performs one rolling restart; subsequent upgrades are stable).

Token rotation is replacement (the recorded mint API keeps an old token valid for a 24 h overlap); revocation is immediate in the static model (redeploy without the token). The recorded mTLS-with-identity-classes model for internal surfaces is post-v1.0.0 hardening; the implemented internal restriction is the bearer token's `class` plus optional `principal_id` (§5.4 — `QueryErrorRate`, `IngestDeployEvents`, and `PutWorkspaceTelemetrySettings` require the internal class; price-book APIs require `platform` scope; purge APIs require `telemetry.admin` or `platform` plus matching workspace/project containment).

### 7.2 Telemetry redaction (storage side)

Lens treats upstream enforcement as **defense-in-depth, never trust**: the ingest pipeline re-applies redaction before anything reaches the store.

**Implemented (unconditional credential pass, ruleset version 2):** the ordered ruleset replaces matches with `[REDACTED:{rule_id}]` and reports per-rule hits via `lens_redaction_ruleset_hits_total{rule}` plus `lens_redaction_ruleset_info{version}`. Credential detectors run first: `credential_bearer`, `credential_x_api_key`, `credential_api_key`, `credential_authorization`, `credential_provider_key` (Anthropic `sk-ant-`, OpenAI `sk-proj-`/`sk-svcacct-`, generic 16+-char `sk-`); then PII detectors: `email`, `credit_card` (Luhn-validated), `ssn`, `iban` (mod-97 validated), `aws_access_key`, `gcp_api_key`, `slack_token`, `stripe_key`, `jwt`, `phone` (validated digit shape), and `high_entropy` (Shannon ≥ 3.5 bits/char, ≥ 3 character classes, adjacent to key-ish context). The scrub runs over usage-record free-text fields (`request_id`, `trace_id`, `model`, `region`, `cost.currency`, `enforcement.budget_scopes`, `attempts[].provider/model/provider_request_id/status`) and over OTLP span names, status messages, attributes (keys and values), and resource attributes. Redaction density is observable via `lens_redaction_hits_total{field}` without exposing content.

**Bodies and leak guard (implemented):** body attributes `weftplane.body.prompt`/`completion`/`tool_input`/`tool_output` (aliases `gen_ai.prompt`/`gen_ai.completion`, canonical wins per kind) are removed from generic span attributes and never stored raw. They are stored **only** when the workspace has opted in through the settings cache (`store_bodies=true`; pushed entries missing/stale beyond 60 s fail closed; env-seeded entries are static), redacted with the same ruleset, leak-checked with the full ruleset (`ContainsCredential` scans every detector, not only credential rules), UTF-8 truncated at 16 KiB with a `truncated` flag, and written with `redaction_ruleset`, `char_count`, and the workspace retention tier (§4.3, max 30 days). Any record whose scrub pass still matches any ruleset detector (credential or PII) is dropped and counted in `lens_redaction_leak_suspected_total`. A canary monitor replays 13 planted canaries at startup and every `LENS_CANARY_INTERVAL` (default 24 h), incrementing `lens_redaction_canary_runs_total` and per-survivor `lens_redaction_canary_hits_total` (`internal/redact/canary.go`).

**What metadata IS stored (always):** span structure and timing, status/error type, model/provider, token counts and cost, tool names, MCP server names, `release_digest`, cluster — plus per-field redaction counters so operators can see redaction density without seeing content.

### 7.3 Query authorization

**A principal sees only the telemetry of workspaces/projects its credentials cover.** A viewer in workspace A querying workspace B's usage gets `403 telemetry-scope-denied` — there is no cross-workspace telemetry aggregation UI (platform-level rollups are a platform-admin capability via `platform`-scope bindings, evaluated identically).

- Enforcement point 1 — Core (§5.5): resolves principal + RoleBindings (deny-by-default), forwards the asserted scopes. *(Recorded; the implemented path is the scope set carried by the bearer token itself.)*
- Enforcement point 2 — Lens (authoritative for data): re-validates that every workspace/project filter in the query is contained in the asserted scopes; containment follows the platform scope model (`platform ⊃ workspace ⊃ project ⊃ resource`, the Core design §6.2). Default when a caller has no matching scope: **deny**. Unauthenticated: nothing (no public Lens endpoints — `/healthz`, `/readyz`, and `/metrics` are the only unauthenticated surfaces, on the ops port).
- Oracle-free denial: `403 telemetry-scope-denied` is evaluated before any data-dependent computation and is **byte-identical** whether the named workspace/project exists or has telemetry — scope denial is not a cross-workspace existence oracle.
- Service identities: the internal token class gets `QueryErrorRate`, `IngestDeployEvents`, and `PutWorkspaceTelemetrySettings` (plus deploy-event/settings scope checks); the human class gets the query set on behalf of authenticated principals; the `platform` scope gates `PutPriceEntry`/`ListPriceEntries` and cross-workspace purge. `RequestPurge` requires the explicit `telemetry.admin` capability scope (or `platform`) in addition to workspace/project containment — a plain workspace-scoped token is denied. Internal calls are **not** an authz bypass — every call carries an explicit scope and workspace/project containment is re-checked; a call without scope is denied. A `principal_id` on a query token becomes the ledger `requested_by` and purge ownership check.

Reads of audit data are a different API entirely (`/v1/audit`, Core, roles `admin`/`auditor` — the Core design §5.2); Lens grants nothing audit-shaped.

### 7.4 Single-writer enforcement

The single-writer principle ("exactly one writer per store") is enforced mechanically, not by convention:

1. **DB grants:** only Lens components hold `lens_writer` (INSERT + migration DDL). No other component's DB role has any `lens` grant; Lens's role has no grants outside `lens`. `lens_reader` (SELECT-only) is **disabled by default**; when enabled it is denied grant on `lens.span_bodies` and `lens.ingest_credentials` — the two tables an operator must never expose — and its enablement is logged for ops review.
2. **Network:** default-deny NetworkPolicy; store ingress allows store ports from Lens pods only (§9.1).
3. **Verification drill:** a CI/ops drill attempts writes from non-Lens roles and read-side overexposure checks — any success is a release blocker.

The role split is implemented by the embedded migration `005_roles.sql`: `lens_writer` is NOLOGIN with schema USAGE/CREATE, table/sequence DML and default privileges (SELECT-only on the non-updatable `token_usage` view; migration `007_role_view_privileges.sql` revokes the writer's INSERT/UPDATE/DELETE on that view so installs that recorded 005 before this correction converge); `lens_reader` is NOLOGIN with SELECT only on the non-secret tables and `token_usage`, and is explicitly revoked from `span_bodies`, `ingest_credentials`, and `schema_migrations`. Migration 005 issues `CREATE ROLE`, so a non-superuser migration DSN needs `CREATEROLE` or pre-created `lens_writer`/`lens_reader` roles (documented in `chart/README.md` and `README.md`). The chart's default-deny NetworkPolicy permits only Lens listeners (ingress; query 9443 restricted to same-namespace pods by default plus optional `networkPolicy.ingress.queryFrom` peers, with ingest `from` and ops `opsFrom` configured separately), cluster DNS, and Postgres port egress (optionally pinned to a database CIDR). The testcontainers store suite covers the grants (`lens_reader` insert denied, body/credential tables hidden, writer `token_usage` DML denied, non-Lens role denied).

The `lens_reader` role exists for T3 enterprise data export (BI tools) — but the API is the supported interface; the SQL role bypasses §7.3 authz and is therefore (a) off by default, (b) body-table-excluded, (c) documented as operator-owned risk.

### 7.5 Ingest quotas and rate limits

Lens owns its data-path limits and prefers degradation to exhaustion:

| Limit | Default (chart values) | Behavior on excess |
|---|---|---|
| Per-cluster ingest | 2 000 spans/s, 8 MiB/s (burst 2×) (`quota.clusterSpansPerSec`, `quota.clusterBytesPerSec`) | `429` problem+json `telemetry-quota-exceeded` (OTLP/HTTP) / gRPC `RESOURCE_EXHAUSTED` with `retry-after` trailer (gRPC) and `Retry-After` (HTTP); `lens_ingest_quota_rejected_total{scope}`; collector persist-queue absorbs bursts |
| Per-workspace ingest | 5 000 spans/s aggregate across clusters (`quota.workspaceSpansPerSec`) | same, scope `workspace_spans` |
| OTLP message size / export caps | 4 MiB / 10 000 spans | reject `telemetry-schema-rejected` / partial-success per span |
| usage-v1 batch caps | 4 MiB / 10 000 records | reject `telemetry-schema-rejected` (413) |
| Body size per record | 16 KiB | truncate UTF-8 + `truncated` flag (never drop the record) |
| Ingest queue/disk | collector `file_storage` + operator watermark | persistent queue absorbs outages; operators size hostPath and alarm on free space — never disk exhaustion |
| Query rows / time | 50 000 / 30 s | `429 telemetry-query-budget-exceeded` |
| Query concurrency | 10 per workspace | queued ≤ 2 s then 429 |

The quota limiter is an in-process token bucket (`internal/quota`) shared by usage-v1 and OTLP/HTTP/gRPC, keyed by cluster and workspace, with atomic all-or-nothing `AllowBatch` for usage batches and whole-export admission for OTLP (spans + proto bytes). Burst is rate × `quota.burstMultiplier`; a zero rate disables that dimension. Env overrides: `LENS_QUOTA_CLUSTER_SPANS_PER_SEC`, `LENS_QUOTA_CLUSTER_BYTES_PER_SEC`, `LENS_QUOTA_WORKSPACE_SPANS_PER_SEC`, `LENS_QUOTA_BURST_MULTIPLIER`. Counters are per pod (no shared limiter store; multiply by replica count). Quotas are static chart/env config; sourcing them from Core's quota system is deferred (OQ6). Human-facing REST is rate-limited at Core's edge; Lens adds the query guards above.

The 4 MiB body / 10 000 record/export caps, the query-side budget guards, and the ingest token-bucket quota gate with truthful 429/RESOURCE_EXHAUSTED responses are implemented.

### 7.6 Lens is not an audit store

Platform amendment A2 splits durable audit: Core owns platform/IAM/orchestration audit (`events.audit_log`), Gate owns policy/approval decision audit (`gate.decisions`) — two independently anchored chains correlated by `request_id`. **Lens is not a third chain and must never become one:**

- `wftctl audit` reads Core's `/v1/audit` (C1); Lens exposes no audit endpoints.
- `lens.deploy_events` and the purge ledger are operational telemetry — no hash chain, no write-ahead ordering, no external anchor, and no audit-shaped read API. They must not be presented (in Console or CLI) as audit history.
- Lens's own mutations (price book, purge, ingest-token lifecycle) are audited **by Core** as proxied C1 requests (write-ahead per the Core design §6.8) — Lens does not self-audit.
- Lens's DB role holds no UPDATE/DELETE beyond the bounded ingest/purge/retention paths (`lens_writer` DML + schema DDL; purge/retention execute bounded `ctid` deletes and are ledger-recorded).

Rationale: audit requires guarantees (external anchors, INSERT-only roles) that a high-volume telemetry store would violate by design; conflating them would either weaken audit or cripple telemetry.

### 7.7 RBAC and `secrets: none`

Lens's Kubernetes surface is minimal — **no Kubernetes API access at all**: the chart renders a single ServiceAccount with `automountServiceAccountToken: false` (on the ServiceAccount and the pod spec) and no Roles or RoleBindings, because Lens talks to Postgres and its own listeners only. The DB DSN arrives via `secretKeyRef` (kubelet-resolved) — Lens code never reads Secret objects directly, and no provider keys or other secret material ever reach Lens.

Platform RBAC rows (Core's permission matrix): new actions `telemetry.read` (granted to admin, publisher, deployer, viewer — not auditor, whose charter is audit; not approver) and `telemetry.admin` (workspace admin for own-workspace purge; platform admin for price book and cross-workspace purge). Lens expects the `telemetry.admin` action to be carried on query tokens as the explicit `telemetry.admin` capability scope alongside `workspace:{uuid}` containment; `RequestPurge` denies workspace-scoped tokens that lack that capability.

### 7.8 Threat model

| Threat | Vector | Mitigation |
|---|---|---|
| Info disclosure | Secrets/PII in traces or bodies | §7.2 full ruleset (ruleset version 2) with credential pass unconditional; bodies opt-in + redacted + capped + tiered; leak-suspected drop; periodic canary |
| Info disclosure | Cross-tenant telemetry reads | §7.3 dual enforcement (Core assert + Lens re-check); deny-by-default; scope-set scoping |
| Info disclosure | `lens_reader` SQL role abuse | NOLOGIN and off by default; body/credential/migration tables excluded; enablement logged (§7.4) |
| Tampering | Cost/pillage of price book to misattribute spend | Platform-admin-only via scope-checked API; effective-dated monotonic entries with overlap rejection; Core write-ahead audit once proxied (OQ1) |
| Tampering | Rewriting stored telemetry | `lens_writer` DML is limited to ingest/purge/retention paths (purge/retention ledger-recorded); backups encrypted |
| Spoofing | Forged cluster/workspace attributes inflating quotas or poisoning the rollout-abort signal | Server-side identity stamping (§7.1); client claims overwritten |
| Spoofing/DoS | Compromised pod in cluster X fabricates well-formed telemetry under X's identity (quota theft; poisoned `QueryErrorRate`) | Residual accepted (producers are untrusted content sources; quotas bound volume); the Fleet abort gate must corroborate an error-rate signal with Ready-regression from the control stream before aborting |
| DoS | Ingest flood, disk exhaustion | §7.5 token-bucket quotas + 429/RESOURCE_EXHAUSTED with Retry-After + collector persistent queue and memory limiter |
| DoS | Expensive queries (cartesian group-bys) | §5.4 row/time/concurrency guards; cursors time-bound |
| Repudiation | "I never requested that purge" | Core write-ahead audit of purge requests; the purge ledger is operational corroboration only (§7.6) |
| Elevation | Lens SA reads secrets or CRs | §7.7 — no Kubernetes API access; DSN via `secretKeyRef` |

Inherited assumptions from the platform trust model (the platform design §4): the management plane is trusted; tenants are untrusted; Lens extends the model with "telemetry producers are untrusted content sources" — everything they emit is data, validated and redacted, never instructions (the platform's prompt-as-data rule applies to telemetry pipelines too).

## 8. Testing strategy

| Layer | Approach |
|---|---|
| Unit | Redaction fixtures (canary in → canary absent out); schema validation (required/optional/unknown-major matrix); price-book effective-dating and overlap rejection; dedup precedence unit tests; quota counter windows |
| Store | Testcontainers suite: migrations apply clean (idempotent re-apply after a crash between apply and record), TTL/rollup correctness, insert-if-absent dedup |
| Contract (C9) | Generated ConnectRPC suite; **fixture package published** (`api/fixtures/`) consumed by Gateway and runtime CI |
| Event consumer | Stub Core stream: `wefteventversion` matrix (1 = stored, 2 = skipped+metric, malformed = dropped+metric), cursor replay after disconnect, at-least-once duplicate tolerance |
| Integration (T0 kind) | Instrumented agent → traces + cost queryable; proxy-metered-only agent (no spans) → cost still attributed (fallback path); deploy-event timeline populated |
| Load / backpressure | Sustained 5k spans/s on T1-sized env: lag p95 < 10 s (§11); quota-exceeded → 429 + Retry-After, zero disk growth beyond watermark |
| Security | Single-writer violation drill (§7.4); cross-workspace query authz matrix (§7.3 probes); purge verification incl. bodies-first; redaction canary monitor; authz bypass attempts via direct 9443 with wrong identity classes |

The implemented suite covers the contract-fixture pin, per-package unit tests (redaction ruleset + canary, quota limiter, settings cache, aggregate/body conversion, deploy-event processor, query operations), the store integration suite (testcontainers Postgres: migrations, aggregate dedup, price book, purge, retention, bodies, cursors, role split), chart lint/template rendering, and the HTTP/gRPC transport quota/error paths. Load/backpressure and kind integration layers remain targets for the deployment lane.

## 9. Deployment and operations

### 9.1 Packaging, ports, and topology

- **Packaging:** the `weftplane-lens` chart (installable standalone; umbrella default) — one Deployment running the `lens` binary with the `lens-ingest` (4318/4317/8081) and `lens-api` (9443) Services in front, a single token Secret with fail-guards on every token-bearing reference (self-provisioned from the structured `telemetry` block, reusing stored live Secret values across upgrades, plus a `checksum/telemetry` pod annotation computed at render time that rolls Lens when the secret content changes — a rollout trigger only, not tamper protection), explicit token values validated to >= 32 characters at render, optional `image.digest` pinning (`repository@sha256:...`; malformed digest fails render), a default-deny NetworkPolicy, and `automountServiceAccountToken: false`. With `ingestToken.create=false` the chart renders no Secret and does not validate external Secret contents: the operator supplies the required keys (`token` or `tokens`, plus `otlp-bindings`, `query-tokens`, `cursor-key`, and `lens-query-token` as enabled) with >= 32-character tokens. The `weftplane-lens-collector` chart (user-cluster DaemonSet, T2+/T3) ships in `charts/weftplane-lens-collector` with edge redaction/batching, an `emptyDir` `file_storage` queue by default (`hostPath` opt-in; the root `storage-init` initContainer is opt-in and only valid with `hostPath`, with a documented pre-create alternative), digest-pinned collector and busybox images, no RBAC, and a default-deny NetworkPolicy allowing OTLP ingress, Health/metrics ingress, cluster DNS, and egress to the `lens.endpoint` host/port. Images `ghcr.io/weftplane/weftplane-lens`, multi-arch; cosign signing is recorded but not shipped — there is no published cosign/SBOM verification story for the released images.
- **Ports:** 4317 OTLP/gRPC (only when OTLP bindings are configured), 4318 OTLP/HTTP + usage-v1 (ingest; `/v1/traces` only when OTLP is enabled), 9443 ConnectRPC (query; only when query tokens are configured), 8081 ops (`/healthz`, `/readyz`, `/metrics`).
- **Config:** env + `secretKeyRef` only — `LENS_DATABASE_URL` (Postgres DSN; the `lens` schema, expand-only embedded migrations apply at boot), `LENS_INGEST_TOKENS`, `LENS_OTLP_BINDINGS`, `LENS_QUERY_TOKENS`, `LENS_CURSOR_KEY`, `LENS_QUOTA_CLUSTER_SPANS_PER_SEC`, `LENS_QUOTA_CLUSTER_BYTES_PER_SEC`, `LENS_QUOTA_WORKSPACE_SPANS_PER_SEC`, `LENS_QUOTA_BURST_MULTIPLIER`, `LENS_RETENTION_INTERVAL`, `LENS_RETENTION_SPANS_DAYS`, `LENS_RETENTION_USAGE_MONTHS`, `LENS_RETENTION_DEPLOY_EVENTS_DAYS`, `LENS_RETENTION_PURGE_LEDGER_MONTHS`, `LENS_CANARY_INTERVAL`, `LENS_WORKSPACE_SETTINGS` (inline JSON or Secret ref via chart). Fail-closed rules: no DSN or no ingest token ⇒ exit 1; no OTLP bindings ⇒ `/v1/traces` is not mounted and the 4317 listener never opens (usage-v1 stays up); no query tokens ⇒ the 9443 listener never opens (ingest stays up); a malformed token payload, quota/retention/canary config, settings JSON, or a cursor key < 32 chars ⇒ exit 1. The chart additionally rejects explicit token values < 32 chars and malformed legacy token JSON at render, but server-side only cursor-key >= 32 is enforced (ingest/OTLP/query tokens are non-empty-checked only), so external Secrets (`ingestToken.create=false`) rely on operator-supplied >= 32-char tokens.
- **Backups:** store snapshots + restore drills; PITR is *not* an SLO for telemetry, but rollup tables must survive restore.
- **Runbooks:** ingest lag breach; quota storm; mutation backlog (purge stalls); TTL merge lag; disk watermark trips; event-consumer cursor stall.

### 9.2 Capacity model

The platform design §7 defers the capacity model here ("telemetry is the dominant load"). Model:

```
spans/day        = releases × runs/day/release × spans/run
token_usage rows = llm.calls/day = releases × runs/day × llm.calls/run
```

| Scenario | Releases | Runs/release/day | Spans/run | llm.calls/run | Load |
|---|---|---|---|---|---|
| T1 baseline | 50 | 100 | 40 | 10 | 200 k spans, 50 k calls per day — ~2 spans/s avg, 20/s peak |
| Growth | 500 | 200 | 40 | 10 | 4 M spans, 1 M calls per day — ~45/s avg, 450/s peak |
| Fleet scale | 2 000 | 200 | 40 | 10 | 16 M spans, 4 M calls per day — ~185/s avg, 2 k/s peak |

- **Storage:** post-compression ~100–200 B/span → fleet scale ≈ 1.6–3.2 GB/day raw spans; with 30-day TTL ≈ 50–100 GB steady for traces; `token_usage` (13-month TTL) ≈ 5–15 GB; rollups negligible. Rule of thumb: **≈ 6 GB steady-state per 1 M spans/day** at default tiers.
- **Compute:** ingest headroom ≈ 5 000 spans/s per 2 vCPU/8 GiB replica (batch + redact + insert, validated in the §8 load suite); T1's 2 vCPU/8 GiB store baseline holds ~20× the T1 baseline load; fleet scale needs ~4 ingest replicas and 8 vCPU/32 GiB or the T3 split.
- **Escape valves:** TTL tiers, quotas (§7.5), drop-with-metric, and narrow group-by rollups for dashboards instead of raw scans.

### 9.3 Metrics and alarms

Emitted on the ops port (`:8081/metrics`, Prometheus text format, plus the standard Go runtime collectors):

- `lens_ingest_usage_accepted_total`, `lens_ingest_usage_duplicates_total`, `lens_ingest_reject_total{reason}` — usage-v1 ingest (§5.2), including aggregate rows
- `lens_ingest_spans_accepted_total`, `lens_ingest_spans_duplicates_total`, `lens_ingest_spans_rejected_total{reason}`, `lens_ingest_spans_resource_truncated_total` — OTLP spans (§5.1)
- `lens_ingest_unbound_token_total{transport}` — refused ingest bearers, by transport (`http`/`grpc`); refusals log a token fingerprint, never token material
- `lens_ingest_schema_rejected_total{version}` — records dropped for an unsupported schema major (§5.1)
- `lens_ingest_quota_rejected_total{scope}` — batches/exports refused by the quota gate (`cluster_spans`, `cluster_bytes`, `workspace_spans`) (§7.5)
- `lens_ingest_span_bodies_total` — opt-in span bodies redacted and persisted (§7.2)
- `lens_redaction_hits_total{field}` — redaction pass hits by field (§7.2)
- `lens_redaction_ruleset_hits_total{rule}`, `lens_redaction_ruleset_info{version}` — per-detector hits and active ruleset version
- `lens_redaction_leak_suspected_total` — records dropped because material matched a ruleset detector (credential or PII) after the redaction pass
- `lens_redaction_canary_hits_total`, `lens_redaction_canary_runs_total` — canary survivors and completed runs
- `lens_event_accepted_total`, `lens_event_duplicates_total`, `lens_event_schema_skipped_total{type,version}`, `lens_event_invalid_total{reason}` — deploy-event stream (§3.3)
- `lens_settings_stale_total` — workspace-settings lookups that fell back to fail-closed defaults (§4.3)
- `lens_retention_deleted_rows_total{table}` — rows deleted by the retention job (§4.3)
- `lens_purge_runs_total{status}` — purge executions by outcome (`completed`, `failed`, or `pending` when interrupted) (§5.7)

Recorded series still deferred: ingest-lag p95 histogram, query-latency histogram, event-consumer lag, and disk-watermark queue metrics. Recommended alarms: rejection spikes (`lens_ingest_reject_total`, `lens_ingest_spans_rejected_total`), unbound-token refusals, store-unavailability (`/readyz`), duplicate-rate anomalies, quota-rejection spikes, canary hits > 0, settings staleness, purge failures, and retention errors.

### 9.4 Air-gapped operation

Per the platform air-gap requirement, Lens functions with **zero external egress** (the only allowed egress in any topology is the LLM providers via Gateway — never Lens):

- The price book is populated only through `PutPriceEntry` (or operator seeding) — no external pricing lookup, ever.
- Collector **local mode**: the chart's DaemonSet buffers to `file_storage` on `storage.path` (hostPath) and forwards to the in-cluster or management `lens-ingest` when reachable; nothing leaves the air-gapped estate. Mirror the collector image (and the `storage.initContainer` busybox image, or pre-create `storage.path` as UID/GID 10001 mode 0750 with `storage.initContainer.enabled=false`) for offline installs.
- The store is in-cluster (T0/T1) or customer-managed (T3); no telemetry SaaS calls, no license phones-home. The default-deny NetworkPolicy allows only DNS, the Postgres port (`networkPolicy.egress.database.cidr` for external DBs), ingest/ops listeners (separate peer lists), and query ingress restricted to same-namespace pods by default (9443 is closed at the network layer when `querySameNamespace=false` and `queryFrom` is empty).
- Ingest tokens are provisioned locally (chart Secret / platform-provisioned Secret); no external CA dependency for the token path. Explicit chart token values must be >= 32 characters; an external Secret (`ingestToken.create=false`) is not content-validated by Helm, so operators must supply the required keys and >= 32-character tokens. The collector reads its token from an existing Secret via `secretKeyRef`.

## 10. Risks

| # | Risk | Impact | Mitigation |
|---|---|---|---|
| 1 | Gateway metering-attribute contract drifts | Ingest rejects or mis-attributes producer data | Versioned schema + fixtures frozen (`api/schemas/usage-v1.json` + `api/fixtures/`); unknown-major drop-with-metric keeps the pipeline alive; the fixture package gates Gateway CI both ways |
| 2 | 5% reconciliation criterion fails (estimation drift, missing attrs) | Attribution trust lost | Required-attribute enforcement at ingest; provider-reported precedence (§5.3); the reconciliation view isolates the delta source; invoice import (§11) as arbiter |
| 3 | Single-node store operational burden for T0/T1 users | Support drag | Pinned version, embedded defaults that just work, externalization documented; restore drills |
| 4 | Purge mutations stall batch ingest | GDPR deletes lag or ingest degrades | Batched `ctid` deletes (2 000 rows), bodies-first ordering, three bounded attempts with backoff, ledger/attempt visibility (§5.7) |
| 5 | Dual emission (agent + Gateway) double-counts spend | Attribution inflation, trust loss | Dedup keys + precedence (§5.3) with dedicated test-suite rows |
| 6 | `lens_reader` enabled in the field exposes metadata | Tenant data leak | NOLOGIN and off by default, body/credential/migration tables revoked, enablement logged (§7.4) |
| 7 | Capacity model off by an order of magnitude (adoption spike) | Lag SLO breach | §9.2 rules of thumb + load suite; horizontal scaling; quotas degrade gracefully before the store does (§7.5) |
| 8 | Store version churn (JSON/lightweight-delete features) | DDL or purge breaks | Pin + §11; the DDL sketch uses conservative types |

## 11. Open questions

| # | Question | Owner | Target | Disposition |
|---|---|---|---|---|
| 1 | **Core-side carries:** the internal event-stream endpoint (§3.3), the C1 proxy routes (§5.5), the `telemetry.read`/`telemetry.admin` permission-matrix rows (§7.7), and `workspace.settings.telemetry` (store_bodies + retention tier, §4.3) | Core owners | next minor | **Lens side complete; Core pending (cross-repo).** Lens ships the internal-class `IngestDeployEvents` stream and `PutWorkspaceTelemetrySettings` RPC, all query/price/purge/deploy-event RPCs, `lens_writer`/`lens_reader`, and the default-deny NetworkPolicy. Core must add the event sender, proxy routes/permission rows, and settings push sender. |
| 2 | **Budget spend read-back:** if Gateway budget enforcement needs spend-to-date from a store, which service serves it? Lens is *not* on the enforcement path (§7.6); a read-back contract would be a new C-index addition. | Gateway owners + platform | post-v1.0.0 | **Deferred.** No Lens endpoint added; Lens remains post-hoc analytics only. |
| 3 | **Fleet rollout-abort consumption of `QueryErrorRate`** (platform §10): adopt the internal endpoint or define a Fleet-owned signal? The method is internal-class-only and unreachable to dev bearer tokens until mTLS identities land (§5.4, §7.1). | Fleet owners | post-v1.0.0 | **Lens endpoint shipped; Fleet adoption pending.** `QueryErrorRate` is internal-class-only; Fleet needs token provisioning/mTLS identities and client adoption. |
| 4 | **Console deep-link + UI labeling:** `wftctl dashboard --link` token format/lifetime; guarantee dashboards label deploy events as telemetry (not audit, §7.6) | Console + CLI owners | next minor | **Deferred (Console/CLI).** No Lens deep-link token type exists; Console/CLI must implement and label deploy events as telemetry. |
| 5 | **Invoice import format** (per-provider CSV → invoice-source rows) for the reconciliation arbiter | Lens owners | post-v1.0.0 | **Deferred.** No ingestion endpoint or schema table added; reconciliation remains agent-span vs gateway-metered deltas. |
| 6 | **Dynamic ingest quotas** sourced from Core's quota system vs static chart config | Lens + Core owners | post-v1.0.0 | **Static quotas shipped; dynamic deferred.** Per-pod token buckets via env/chart values (`LENS_QUOTA_*`); Core-sourced dynamic limits are not implemented. |
| 7 | **Tail sampling / trace-volume controls** for high-volume fleets (policy shape, who owns the policy) | Lens owners | post-v1.0.0 | **Deferred.** The edge collector chart ships redaction/batch/persistent queue but no tail_sampling processor; policy ownership unresolved. |
| 8 | **Store pin for the scaling path:** ClickHouse version with lightweight deletes + JSON type; Keeper/replication layout for T3 | Lens owners | when T3 scale demands | **Deferred.** Postgres is pinned for v1.0.x; the ClickHouse DDL remains a sketch until T3 scale demands it. |
| 9 | **Multi-currency** price book (conversion, display) | Lens owners | post-v1.0.0 | **USD shipped; multi-currency conversion deferred.** Price entries validate ISO-4217 currency, default USD, and require one currency per provider/model; no FX conversion or multi-currency rollout display. |

The producer-side metering binding (the C8/C9 seam) is **resolved**: the Gateway's frozen `usage-v1` record (`api/schemas/usage-v1.json`, fixture-pinned) is the binding, and §5.1 fixes what Lens requires of OTel spans.

## 12. Design decisions

| Decision | Rationale | Alternatives |
|---|---|---|
| **Postgres `lens` schema at v1.0.0** (`usage_records`, `spans`, `span_bodies`, `price_book`, `deploy_events`, `purge_ledger`, `event_cursors`, unified `token_usage` view; pgx; embedded expand-only migrations 001–008; NOLOGIN `lens_writer`/`lens_reader` roles) — the §4.2 ClickHouse DDL remains the deferred scaling path for high-volume topologies. | Operational simplicity at the scale v1.0.x serves; the DDL sketch stays as the scaling blueprint with conservative types | ClickHouse from day one (rejected: ops burden for T0/T1 users); wide OTel fork (`otel-*` tables, rejected: attribution columns become slow JSON paths) |
| **Native OTLP receivers at v1.0.0** (4317 gRPC / 4318 HTTP, started only when OTLP bindings are configured) plus the optional edge collector DaemonSet chart (`charts/weftplane-lens-collector`) that redacts/batches/queues (`emptyDir` default, `hostPath` opt-in); a custom Collector distribution remains deferred. | One binary for T0/T1 with no distro supply chain; T2/T3 can add the upstream collector without forking; the pipeline shape (auth → redact → validate → stamp → write-through) is preserved | Hand-rolled OTLP server without the pipeline ordering (rejected: re-implements retry/batch badly); vendor distribution (rejected: supply chain) |
| **Versioned ingestion schema** (`weftplane.ingest.schema_version` / `usage_schema_version`; fixtures published per major); additive within a major, breaking changes bump it; unknown majors drop-with-metric and the producer re-emits (dedup makes re-emission a no-op). | Producer-independent evolution (Gateway, runtimes); keeps the pipeline alive across version skew | Reject-all-unknown (fragile cross-repo upgrade); no versioning (schema drift breaks silently) |
| **usage-v1 ack semantics: write-through before 2xx, per-record rejects ride the ack** (never fail the batch — a producer's zero-loss outbox would poison-retry a 4xx); canonical-hash dedup (unique index + insert-if-absent) makes redelivery a no-op. | 202 means durably persisted, crash windows are safe, and the emitter's retry loop stays healthy | Fail-the-batch on first bad record (rejected: poison-retry); ack-before-persist (rejected: 2xx would lie) |
| **Dedup via matching key + precedence** — provider-reported usage records over estimated records and `llm.call` spans, ties by ingest time; loser rows retained (estimation audit), excluded from the winning projection. Aggregate metering records carry a bucket/model digest key and hash and feed `token_usage` as requests plus tokens. | The Gateway observes provider responses; agent instrumentation may estimate; estimation quality stays auditable; aggregated records avoid per-call span volume | Drop agent spans on conflict (loses estimation telemetry); last-write-wins (non-deterministic) |
| **Redaction: credential-shaped material unconditional everywhere** with the full ordered ruleset v2 (`[REDACTED:{rule_id}]`), leak guard, and canary monitor; bodies opt-in per workspace, redacted + capped at 16 KiB + tier-TTL'd; metadata always stored. | "Never stored raw" made mechanical; verification is testable | Redact-at-query-time (bodies at rest stay raw — violates the storage-side spec); global opt-in (weakens tenancy) |
| **Retention: configurable TTL tiers per table + per-workspace body tiers (max 30 d); purge = ledgered pending→running→completed/failed jobs, retries with backoff, batched `ctid` deletes (2 000 rows), bodies first, expected-count-verified** (§4.3, §5.7). | Retention limits + GDPR-style delete without exotic infra; retries bound delete latency | `ALTER DELETE` only (queue starvation risk); no verification (silent partial deletes) |
| **Price book: effective-dated rows, platform-admin-managed via the Core-proxied `PutPriceEntry`/`ListPriceEntries` API, USD at v1.0.0, overlap rejection, supersede prior open row, as-of reads, ingest-side resolution when producer cost is absent; no retroactive re-pricing** (explicit re-price job only). | Money as integers; history-preserving; auditable via Core write-ahead audit | Config-file price book (no history); retroactive recompute (silent cost rewrites) |
| **All human reads via the Core proxy** (§5.5, Core-side pending); `lens_reader` SELECT role off by default, body/credential/migration tables revoked (§7.4); default-deny NetworkPolicy allowing ingest/ops listeners (separate peer lists), query 9443 restricted to same-namespace pods by default plus explicit peers, and DNS/DB egress. The implemented surface is the direct scope-set bearer API. | Central authz + audit; a SQL escape hatch without tenant-scope enforcement is a footgun; network policy limits lateral movement | Console→Lens direct (violates the proxy rule); always-on reader role |
| **Bearer ingest auth everywhere** — one mechanism, no cert ceremony; constant-time digest compare; per-cluster OTLP bindings stamp identity server-side. | Simple to operate T0–T3; mTLS identity classes are post-v1.0.0 hardening (§7.1) | mTLS-only ingest (rejected for v1.0.0: cert ceremony across every topology); trusting client identity claims (rejected: spoofed cross-cluster telemetry) |
| **Lens is not an audit store** (§7.6): `wftctl audit` reads Core C1; `deploy_events`/the purge ledger are telemetry; Lens mutations are audited by Core. | Audit requires guarantees (external anchors, INSERT-only roles) incompatible with telemetry volume | A third audit chain in Lens (dilutes anchors, wrong store) |
| **Deploy-event consumer transport:** internal-class client-streaming `IngestDeployEvents` on 9443 with durable cursors; unknown major versions skipped with a metric and cursor frozen; Core-side sender/proxy pending (§3.3, §11 OQ1). | Keeps event delivery on the existing API listener with idempotent `event_id` insert and replay-safe cursors; Lens stays free of dependency on Core internals | External broker dependency (ops burden); Core direct Postgres writes (violates store ownership) |
| **Ingest limits: batch/message bounds + per-pod cluster/workspace token-bucket quotas implemented** (§7.5) with RFC 9457 `429` + Retry-After and gRPC RESOURCE_EXHAUSTED, plus query-side guards; dynamic Core-sourced quotas and disk-watermark shedding remain deferred. | Prefer degradation to exhaustion; truthful refusal dimensions; per-pod buckets fit T0–T2 without shared state | Reject-all (availability loss); buffer-forever (disk death); shared quota service (new coupling) |
| **Lens serves no enforcement-path reads** — budget/quotas stay Gate/Gateway; Lens is post-hoc analytics; a spend read-back would be a new contract (§11). | Keeps telemetry off the data-path critical path; the lag SLO is analytics-grade, not enforcement-grade | Serve spend-to-date (p99 enforcement would inherit ingest lag; fail-closed coupling) |
| **Lens is not an eval scorecard store** (§2.2 non-goal): `QueryReconciliation` returns producer-vs-gateway metering deltas only; eval scoring/grading belongs to Studio. | Avoids duplicate eval storage and conflicting score semantics across services | Adding a scorecard table/API to Lens (duplicates Studio, widens tenancy surface) |
