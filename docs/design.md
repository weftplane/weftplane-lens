# Weftplane Lens — Design

Status: current — **v1.0.1** ([release](https://github.com/weftplane/weftplane-lens/releases/tag/v1.0.1)). Scope: telemetry ingest (OTel), the token/cost store (single-writer), the Lens query API (**C9** — agent telemetry semantic conventions + the Lens query API, §5–§6), deploy-event consumption, redaction/retention/purge, the price book, and the data plane behind Console dashboards and `wftctl` observability views. Parent design: [design-platform.md](https://github.com/weftplane/weftplane/blob/main/docs/design-platform.md) (in the [umbrella repo](https://github.com/weftplane/weftplane)); siblings: [Core](https://github.com/weftplane/weftplane-core), [Registry](https://github.com/weftplane/weftplane-registry), [Operator](https://github.com/weftplane/weftplane-operator), [Gate](https://github.com/weftplane/weftplane-gate), [Fleet](https://github.com/weftplane/weftplane-fleet), [Gateway](https://github.com/weftplane/weftplane-gateway).

## Implementation status (v1.0.0)

Lens v1.0.0 implements the observability sink end to end:

- **usage-v1 ingest** (`internal/ingest`) — `POST /v1/ingest/usage` (§5.2): bearer auth, bare-array batches, per-record validation against the frozen producer contract (`api/schemas/usage-v1.json`, pinned by the fixture suite in `api/fixtures/`), and write-through ack — 202 means durably persisted. Per-record violations are reported in the ack's `rejected` list and never fail the batch (a producer outbox would poison-retry a 4xx). Canonical-hash dedup makes a crash-window redelivery a no-op.
- **Native OTLP receivers** (`internal/otlp`) — OTLP/gRPC on 4317 and OTLP/HTTP on 4318 (§5.1). Per-cluster token bindings stamp `cluster` and `workspace` server-side from the binding; client identity claims are never trusted (§7.1). Invalid spans are dropped with a metric and reported via OTLP `partial_success` — never a retryable transport failure.
- **Postgres store** (`internal/store`) — the `lens` schema with embedded expand-only migrations, plus a unified, deduplicated `token_usage` view over both metering sources (§5.3). The §4.2 ClickHouse DDL is the recorded scaling path for high-volume topologies and is deliberately not built.
- **Credential-shape redaction** (`internal/redact`) — bearer material, `api-key`/`x-api-key`/`authorization` header forms, and `sk-`-shaped provider keys (including `sk-ant-`/`sk-proj-`/`sk-svcacct-`) are replaced with `[REDACTED]` in every free-text field before storage (§7.2). Lens never trusts upstream scrubbing.
- **C9 query API** (`internal/query`) — ConnectRPC on 9443: `QueryTraces`, `GetTrace`, `QueryTokenUsage` (optional group dimensions), `QueryCostRollup`, `QueryReconciliation`, and the internal-class `QueryErrorRate` (§5.4). Authorization is deny-by-default scope sets (§7.3); guards bound page size, rows per query, result bytes, statement time, and per-workspace concurrency; cursors are HMAC-bound to the request that minted them and expire in 24 h.
- **Ops surface** — `/healthz`, `/readyz`, `/metrics` on 8081.

Recorded, not built at v1.0.0 (each remains a design target in the sections below):

- Ingest quotas, rate limits, and the ingest-lag SLO series (§7.5, §9.3) — the implemented ingest bounds are the 4 MiB body cap and the 10 000-record batch cap.
- Aggregate metering records (§5.2) — only per-request records are ingested today.
- The full versioned redaction ruleset, opt-in span-body storage, and the production canary monitor (§7.2) — beyond the credential-shape set above.
- The price-book management API and the purge/retention jobs (§5.6, §5.7) — the `price_book` table and the record-carried cost fields exist; the tooling does not.
- The deploy-event consumer transport (§3.3) — the seam and the `deploy_events` table exist; the consumer ships disabled until Core's event stream lands.
- The custom collector distribution and user-cluster DaemonSet chart (§3.1), the `lens_writer`/`lens_reader` DB-role split, and default-deny NetworkPolicy (§4.1, §7.4).

Sections below describe the full design; where the v1.0.0 implementation differs, this section is the truth.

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

Lens is designed to consume `io.weftplane.*` CloudEvents from Core for deploy/usage context; at v1.0.0 the consumer seam exists but ships disabled (§3.3 and the Implementation status). Lens never serves policy, budget, or enforcement decisions (§7.6). Its SLO obligations: ingest lag p95 < 10 s (the platform design §11), ingest quotas with drop-with-metric, and RFC 9457 `429` on quota rejection (§7.5) — the quota machinery is recorded, not built (Implementation status).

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

## 3. Architecture

### 3.1 Internal decomposition

The design decomposes Lens into an ingest tier, the store, and the query tier:

```
 workload cluster (T2)                          management cluster
┌─────────────────────────────┐            ┌────────────────────────────────────────────────┐
│ agent pods (instrumented or │            │ ┌────────────────────────────────────────────┐ │
│ not) ──▶ weftplane-lens-    │ OTLP egress│ │ lens-ingest (custom OTel collector distro) │ │
│ collector DaemonSet         │═ 4317/4318 ▶│ │  receivers: otlp (grpc/http)               │ │
│  · redaction processor      │  (TLS)     │ │  processors: memory_limiter → authquota →  │ │
│  · file_storage persist     │            │ │    redaction → schemacheck → resource →    │ │
│    queue (disk watermark)   │            │ │    batch                                   │ │
│  T1/T0: agents dial         │            │ └──────┬─────────────────────────────────────┘ │
│  lens-ingest directly       │            │        │ INSERT                                │
└─────────────────────────────┘            │ ┌──────▼──────────────┐                        │
                                           │ │  telemetry store    │◀── reader (SELECT      │
   Core ──proxy (§5.5)────────────────────▶│ │  (§4)               │    only, default OFF)  │
                                           │ └─────────────────────┘                        │
                                           │ ┌────────────────────────────────────────────┐ │
   sa/fleet ──error-rate only─────────────▶│ │ lens-api                                   │ │
                                           │ │  · query API (C9, §5.4)                    │ │
                                           │ │  · event consumer (io.weftplane.* stream)  │ │
                                           │ │  · price book + purge jobs                 │ │
                                           │ └────────────────────────────────────────────┘ │
                                           └────────────────────────────────────────────────┘
```

At **v1.0.0** this ships as **one binary with native OTLP receivers** (no custom collector distribution — that, and the user-cluster DaemonSet, are the recorded T2+ evolution): usage-v1 + OTLP/HTTP share the 4318 listener, OTLP/gRPC serves 4317, the C9 query API serves 9443, and ops serves 8081. Postgres is the only infrastructure dependency.

| Component | Responsibility | Notes |
|---|---|---|
| `lens-ingest` | OTLP termination, per-source auth, schema validation (§5.1), redaction (§7.2), batching, store writes | The recorded custom-Collector-distribution shape (receivers/processors/exporter) keeps redaction/schema/quota first-party; v1.0.0 implements the same pipeline natively. Horizontally scalable. |
| `lens-api` | C9 query API (§5.4), Core event-stream consumer (§3.3), price-book admin, retention/purge jobs, reconciliation views | Small stateless Deployment; the internal identity class is method-restricted (§5.4). |
| `weftplane-lens-collector` | User-cluster DaemonSet (T2+): redaction at the edge, persist queue, egress to `lens-ingest` | Recorded; its own Helm chart from this repo. T0/T1 omit it: agents dial `lens-ingest` in-cluster directly. |
| Store | Traces, token usage, cost rollups, deploy events, price book, purge ledger | v1.0.0: Postgres (`lens` schema); the §4.2 ClickHouse sketch is the recorded scaling path. |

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

Lens consumes `io.weftplane.*` CloudEvents emitted by Core (the Core design §5.6, C11) for deploy/usage context: `release.created`, `release.reconciled`, `release.failed`, `artifact.published`, `agent.connected`, `agent.disconnected`. Transport: an internal **ConnectRPC server stream from Core to Lens** on 9443 — hub-and-spoke (the platform design §6.3) forbids spoke→Core calls, so Lens neither polls Core's Postgres `events` table nor registers a webhook subscription. Semantics: at-least-once, per-type ordered by event time, with a Lens-held cursor; on reconnect the consumer replays from the cursor against Core's retained events. Lens is a *consumer*, never a store of record for events: rows land in `lens.deploy_events` as operational telemetry (§7.6).

*(Recorded: at v1.0.0 the consumer seam exists — a `Consumer` interface plus the `deploy_events` write path — and ships disabled until Core's stream lands. See Implementation status.)*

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

*(Recorded hardening: v1.0.0 ships the store-boundary discipline — a Lens-owned schema accessed with Lens's own DSN — while the explicit role split and NetworkPolicy layer are the recorded path. See Implementation status.)*

UUIDs are UUIDv7 (time-ordered, matching the Core design §4 convention). Hot filter columns (`model`, `provider`, `release_digest`, …) are materialized as real columns; free-form OTel attributes stay JSON-encoded strings (columnar extraction via materialized columns where a filter is hot).

### 4.2 Store DDL

The ClickHouse sketch below is the recorded scaling path; **v1.0.0 ships Postgres** with the equivalent tables (`usage_records`, `spans`, `price_book`, `deploy_events`) plus the unified `token_usage` view (§5.3), in `internal/store/schema/` as embedded expand-only migrations.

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
    valid_to datetime64(3, 'UTC'),            -- 1970 sentinel = current entry (§5.6)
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

`lens.ingest_credentials` (§7.1) is omitted from the sketch for brevity: a small Lens-owned table managed by `lens-api` storing SHA-256 token hashes (same pattern as `iam.api_tokens`, the Core design §4.1) plus cluster label and revocation timestamp.

### 4.3 Retention tiers and TTL

Retention is TTL-driven (§4.2) plus per-workspace tiering for opt-in bodies:

| Data | Default TTL | Workspace tier |
|---|---|---|
| `lens.traces` | 30 days | fixed per install (chart value `retention.tracesDays`) |
| `lens.span_bodies` | 7 days | per-workspace tier 7/14/30 days, **max 30**; stored only when the workspace opts in (§7.2) |
| `lens.token_usage` | 13 months | fixed |
| `lens.cost_rollup` | 25 months | fixed |
| `lens.deploy_events` | 90 days | fixed |
| `lens.price_book` | none (effective-dated) | — |
| `lens.purge_ledger` | 25 months | — |

Workspace tiers are read from the workspace's telemetry settings (Core-owned `workspace.settings`, §5.2 resource) via a cached snapshot with a 60 s staleness bound. If the workspace-settings snapshot is stale beyond 60 s or unavailable, body storage **fails closed**: `store_bodies` is treated as false (no `span_bodies` rows written) and a `lens_settings_stale_total` counter increments until refresh. TTL evaluation is the store's background merge work; the chart tunes the merge timeout so tier downgrades take effect within minutes, not hours. GDPR-style deletion is orthogonal and handled by the purge flow (§5.7).

## 5. Interfaces and APIs (C9)

### 5.1 Ingestion contract: the versioned attribute schema

**C9 semantic conventions.** Lens owns the agent span set (platform §8): `agent.run`, `llm.call` (model, provider, tokens in/out, cost), `tool.call` (mcp server, tool, duration, error), `agent.handoff`. Span names are normative; OTel `gen_ai.*` attribute names are used where they exist (provider, model, usage), with `weftplane.*` attributes for platform identity and cost.

**The versioned ingestion schema.** The metering attribute set Lens requires is published as a versioned contract — **ingestion schema v1**. Producers stamp `weftplane.ingest.schema_version = 1` on each span; unknown majors are **dropped with a metric** (`lens_ingest_schema_rejected_total{version}`) and reported via `partial_success`, never a retryable transport error — additive evolution within a major, breaking changes bump the major (same policy as C11). The Gateway's usage records carry the parallel frozen contract `usage_schema_version = 1` (§5.2).

Required attributes per **`llm.call`** record (span or Gateway metering record — the *consumer side* of the metering contract; **the producer-side binding — how the Gateway emits/stamps these on proxied calls — is owned by the Gateway design (C8)**):

| Attribute | Type | Notes |
|---|---|---|
| `weftplane.ingest.schema_version` | int | **1** in the current schema |
| `weftplane.release.digest` | string | `sha256:[a-f0-9]{64}` — the digest pin |
| `weftplane.workspace` | string | workspace name; Lens resolves to `workspace_id` at ingest |
| `weftplane.project` | string | project name |
| `weftplane.cluster` | string | stamped server-side from ingest identity (§7.1) — client claims ignored |
| `gen_ai.system` | string | provider (`anthropic`, `openai`, …) |
| `gen_ai.request.model` | string | model id |
| `gen_ai.usage.input_tokens` / `gen_ai.usage.output_tokens` | int | required for metering records; `token_source` says provider_reported vs estimated |
| `weftplane.cost.basis` | enum | `price_book` \| `gateway_computed` \| `provider_reported` \| `unpriced` |
| `weftplane.cost.amount_micros` + `weftplane.cost.currency` | int + ISO-4217 | required when basis is `gateway_computed`/`provider_reported` |
| event time | — | span end time (OTel `endTime`); Lens records `ingest_ts` separately and never substitutes server time |
| `weftplane.request_id` | string | X-Request-Id correlation (the Gateway propagates it) |

Optional: `gen_ai.usage.cache_read_tokens`, `gen_ai.response.finish_reason`, `weftplane.agent.name`, `k8s.namespace.name`, `weftplane.gateway.lease_id`, `error.type`. Validation on ingest: a missing required attribute drops the span with a per-span reason, counted in `lens_ingest_spans_rejected_total{reason}` and reported via `partial_success` (never a retryable failure — the emitter's retry would poison-loop on a malformed span); unknown optional attributes are retained under the JSON attributes map.

The same schema governs `tool.call`/`agent.run` spans with the metering subset (identity + timing) mandatory and the token/cost subset absent. Fixture packages (golden valid/invalid records) are published from this repo for the Gateway's and runtimes' CI — the cross-repo contract gate.

### 5.2 Fallback metering path (Gateway-metered)

Two producers emit metering data (platform §8):

1. **Agent spans (primary):** instrumented runtimes emit `llm.call`/`tool.call` spans; the Gateway injects the §5.1 attributes even for non-instrumented agents — this **proxy-side metering is the fallback path that guarantees cost data** and the *fallback source of truth* for token counts (platform R4).
2. **Gateway-metered aggregates (volume escape hatch):** where per-span emission is too hot, the Gateway may emit **1-minute aggregate records** — `weftplane.ingest.aggregate = 1`, carrying bucket start, window (60 s), release digest, model, provider, token sums, request count — one row per `(release_digest, model, window)`. Aggregates carry `token_source=estimated` unless the provider returned usage per call. *(Recorded: not built at v1.0.0 — Implementation status.)*

Rules: per-request records are preferred and are the only form that participates in trace correlation and the 5% reconciliation view (§6.3); aggregates are accepted into the usage store with `dedup_key = {bucket_start}:{release_digest}:{model}:agg` and never silently mixed with per-request dedup keys. Producer-side emission mechanics (span creation vs log-record vs metrics; attribute stamping on proxied calls) are the Gateway design's (C8); this doc fixes only what Lens requires and accepts.

**usage-v1 records.** The Gateway's metering payload — one JSON record per provider attempt, MCP tool call, or A2A hop — is the frozen producer contract (`api/schemas/usage-v1.json`, vendored here and pinned by `api/fixtures/`): required identity fields (`workspace_id`, `release{cluster,namespace,name,digest}` with a `sha256:` digest), the class-conditional provider set (`model` ⇒ `anthropic|openai|azure-openai`; `mcp` ⇒ `mcp`; `a2a` ⇒ `a2a`), required non-negative `tokens_in`/`tokens_out`, and `usage_source` ∈ `provider-reported|estimated`. Records arrive as a bare JSON array with bearer auth; the ack is write-through (§5.3).

### 5.3 Dedup and precedence

When both an agent span and a Gateway metering record describe the same provider call, the usage store must not double-count. At v1.0.0 this is a unified `token_usage` view over both sources:

- **Usage records** dedup on the SHA-256 canonical-record hash at write time (unique index + insert-if-absent), so a crash-window redelivery is a no-op.
- **Cross-source** records dedup at query time on the matching key: `request_id` when present (the Gateway propagates `X-Request-Id` onto proxied calls), else the `{trace_id}:{span_id}` pair propagated through the Gateway. Empty request ids route to per-row fallback keys so they never collapse into one winner.
- **Precedence** picks the winner per key — provider-reported usage records over estimated records and `llm.call` spans, ties broken by ingest time. The loser rows stay stored (audit of estimation quality) but are excluded from the winning projection; cost rollups count the winner only.

Rationale: the Gateway observes the provider's response body, so its token counts are provider-observed; agent instrumentation may estimate. The reconciliation view (§6.3) is where the 5% criterion is measured. Invoice and aggregate sources are recorded evolution (Implementation status).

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
| `RequestPurge` / `GetPurgeStatus` | `POST /v1/workspaces/{ws}/lens/purge`, `GET …/purges/{id}` | workspace admin (own), platform admin (§5.7) | GDPR-style delete |

Query guards (implemented at v1.0.0): default page size 100 / max 1000, max 50 000 rows per query, 30 s server timeout, 10 concurrent queries per workspace (per pod), and an 8 MiB per-request result cap; cursors are opaque, HMAC-bound to the request's filters, and time-bounded (24 h). Over the budget, the query surface returns **429** (`telemetry-query-budget-exceeded`, with the exceeded dimension in the detail — `concurrent_queries_per_workspace` or `result_bytes`); scope denial is **403** (`telemetry-scope-denied`, byte-identical regardless of target state — §7.3); an unknown trace is 404; the store being down is 503. On the ingest side the problem types are `telemetry-schema-rejected` (**422**, whole-body malformed JSON), `telemetry-unsupported-media-type` (**415**, non-array envelope), and `telemetry-schema-rejected` (**413**, over the 4 MiB body or 10 000-record batch bounds); per-record violations are not transport errors — they ride the 202 ack's `rejected` list (§5.2). RFC 9457 `application/problem+json` is the error shape on the REST projections.

### 5.5 Core proxy surface (Console and CLI access)

Console never calls Lens directly — Lens queries are proxied by Core. CLI observability verbs traverse the same proxy (the CLI is not a direct C9 consumer). The proxy routes Core adds to C1:

- `GET /v1/workspaces/{workspace}/lens/traces[?...]` and `…/lens/traces/{traceId}`
- `GET /v1/workspaces/{workspace}/lens/usage[?groupBy=…]`
- `GET /v1/workspaces/{workspace}/lens/cost[?groupBy=project|release|day]`
- `GET /v1/workspaces/{workspace}/lens/deployments/{namespace}/{name}/events`
- `GET /v1/workspaces/{workspace}/lens/reconciliation[?]`
- `POST /v1/workspaces/{workspace}/lens/purge` · `GET /v1/workspaces/{workspace}/lens/purges/{id}`
- `POST /v1/lens/price_book` · `GET /v1/lens/price_book` (platform admin)

*(Recorded: the implemented surface at v1.0.0 is the direct ConnectRPC API of §5.4 with scope-set bearer tokens; the Core proxy routes are Core's to expose.)*

**CLI views boundary.** `wftctl audit` reads **Core's audit API** (`GET /v1/audit`, C1 — Core/Gate-owned chains). It is *not* a Lens view; Lens stores no audit records (§7.6). `wftctl dashboard` operates in two modes: **terminal mode** renders cost/usage tables from the proxied Lens endpoints above; **link mode** (`--link`) requests a short-lived, workspace-scoped deep link that opens the corresponding Console Lens dashboard. No telemetry data flows through the CLI in link mode.

Core asserts the caller's RBAC and forwards the principal's scope set; Lens re-validates scope containment server-side (§7.3) and never honors client-supplied workspace/project filters outside the asserted scopes.

### 5.6 Price-book management API

The price book is Lens-owned state (§4.2): per `(provider, model, unit)` pricing with **effective dating** — a new entry supersedes by writing `valid_to` on the prior current row and inserting a new row with `valid_from = effective`; cost is never rewritten retroactively.

- **Lookup at ingest:** the entry effective at the record's event time (`valid_from ≤ event_time < valid_to`); if none, `cost_basis = unpriced` and `cost_micros = 0` — records are never dropped for lack of price. A backfill re-pricing job can rebuild rollups for a range on explicit admin request (audited, not silently).
- **Currency:** USD at v1.0.0 (ISO-4217); the schema carries currency per entry and per rollup row so multi-currency is additive (§11).
- **Units:** `input_token`, `output_token`, `request`; `micros_per_unit` is integer micros to avoid float money.
- **Management API:** `PutPriceEntry` (platform admin, through the Core proxy) validates monotonic `valid_from`, non-overlapping current entries per key, and rejects `valid_to ≤ valid_from`; `ListPriceEntries` supports as-of queries. Price-book changes are audited by Core as part of the proxied request.
- **Seed data:** the chart ships a seed ConfigMap of list prices per release (documented as estimates; `token_source=estimated` reconciliation surfaces drift vs invoices).

*(Recorded: at v1.0.0 the `price_book` table exists and usage records carry `cost.amount_micros`/`cost.currency`/`price_table_version`; the management API and seed ConfigMap are the recorded evolution — Implementation status.)*

### 5.7 Purge API (GDPR-style delete)

GDPR-style erasure ("right to deletion") is a first-class operation, not a manual `DELETE`:

1. **Request.** Workspace admin (own workspace) or platform admin issues `RequestPurge` via the Core proxy with a scope: whole workspace, project, release digest, explicit trace ids, or a time range. Core records the request in its write-ahead audit **before** calling Lens (fail-closed ordering).
2. **Execute.** `lens-api` runs the purge as a batched **lightweight delete** (`DELETE FROM … WHERE`) per table with the scope predicate; partitions fully inside the scope are dropped outright (`DROP PARTITION`) when that is cheaper. Batches are size-bounded so the mutation queue never starves ingest.
3. **Verify.** Count verification per table; mismatches fail the purge (retry, then `failed` status).
4. **Record.** Result written to the purge ledger (§4.2) — an operational record, **not** audit (§7.6). Core turns completion into the audited event and surfaces it via `/v1/audit` (C11 catalog extension owned by Core).

Bodies are the priority target: `span_bodies` rows for the scope are purged first and the ledger records per-table counts including it. TTL and purge compose — purge is immediate, TTL is eventual.

*(Recorded: not built at v1.0.0 — Implementation status.)*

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

At v1.0.0 the implemented path is: bearer auth (constant-time token compare), redaction, validation (required attributes, schema major), server-side stamping, then write-through — a 2xx from the ack means durably persisted. Invalid spans are dropped with a metric and reported via `partial_success`; the ingest quota gate (step 2) is recorded, not built (Implementation status). The T2 collector adds a persist-queue hop (`file_storage`) with a disk watermark: at 80% it sheds to drop-with-metric, so a Lens outage degrades to *lossy*, never *disk-dead*.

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

*(Recorded: the consumer seam exists and ships disabled at v1.0.0 — Implementation status.)*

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
workspace admin / platform admin → Core      lens-api                          store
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

Failure semantics: verification mismatch → `failed` status + retry with backoff; three failures page ops and the scope is left *fully intact* (no partial-completion claims). TTL and purge are independent (§4.3). *(Recorded: not built at v1.0.0 — Implementation status.)*

## 7. Security considerations

### 7.1 Ingest authentication and identity

Ingest clients authenticate with **bearer ingest tokens**. At v1.0.0 credentials are provisioned statically — the chart renders a Secret (`token`, or a `tokens` allowlist; `LENS_INGEST_TOKENS` env) and per-cluster OTLP bindings (`LENS_OTLP_BINDINGS` JSON mapping token → cluster + workspace). The recorded evolution adds a mint/rotate/revoke API surfaced via the Core proxy (`POST /v1/lens/ingest_tokens` — platform admin; carries cluster label, expiry, revocation). This keeps Lens self-contained (no dependence on the platform CA's agent identity class, which the Core design §7.3 scopes to hub methods). Comparison is constant-time over SHA-256 digests so token length leaks nothing.

Identity stamping: for OTLP, `weftplane.cluster` and the workspace are **stamped server-side from the authenticated binding** — a client-supplied cluster attribute is overwritten (spoofed cross-cluster telemetry would poison per-cluster quotas and the rollout-abort signal). The recorded collector DaemonSet forwards agent telemetry as a pass-through; agent identity inside spans (`k8s.*` resource attributes) is best-effort and never privileged. The usage-v1 path carries `release.cluster` verbatim from the Gateway (post-redaction, inside the trust boundary).

Token rotation is replacement (the recorded mint API keeps an old token valid for a 24 h overlap); revocation is immediate in the static model (redeploy without the token). The recorded mTLS-with-identity-classes model for internal surfaces is post-v1.0.0 hardening; the implemented internal restriction is the bearer token's `class` (§5.4 — `QueryErrorRate` requires the internal class).

### 7.2 Telemetry redaction (storage side)

Lens treats upstream enforcement as **defense-in-depth, never trust**: the ingest pipeline re-applies redaction before anything reaches the store.

**Implemented at v1.0.0 (unconditional, every mode, no opt-out):** credential-shaped substrings are replaced with `[REDACTED]` — bearer material, `x-api-key`/`api-key`/`authorization` header forms, and `sk-`-shaped provider keys (Anthropic `sk-ant-`, OpenAI `sk-proj-`/`sk-svcacct-`, and the generic 16+-char `sk-` form). The scrub runs over usage-record free-text fields (`request_id`, `trace_id`, `model`, `region`, `cost.currency`, `enforcement.budget_scopes`, `attempts[].provider/model/provider_request_id/status`) and over OTLP span names, status messages, attributes, and resource attributes. Redaction density is observable via `lens_redaction_hits_total{field}` without exposing content.

**Recorded evolution (the full versioned ruleset):** ordered detectors — email, phone, credit-card (Luhn-validated), SSN-like, IBAN, AWS access keys, GCP/Slack/Stripe token shapes, JWTs (`eyJ…`), generic high-entropy strings ≥ 24 chars adjacent to key-ish context, with `[REDACTED:{rule_id}]` replacement and ruleset versioning. **Bodies** (`llm.call` prompts/completions, `tool.call` inputs/outputs): never stored raw; stored **only** when the workspace has opted in (`workspace.settings.telemetry.store_bodies = true`, default false), and even then redacted per the ruleset, size-capped (default 16 KiB, `truncated` flag beyond), and written under the workspace's retention tier (§4.3, max 30 days). The recorded leak-suspected guard drops any record whose redaction pass finds credential-shaped material outside a body (`lens_redaction_leak_suspected_total`), and a production canary monitor replays planted canaries daily (`lens_redaction_canary_hits_total`).

**What metadata IS stored (always):** span structure and timing, status/error type, model/provider, token counts and cost, tool names, MCP server names, `release_digest`, cluster — plus per-field redaction counters so operators can see redaction density without seeing content.

### 7.3 Query authorization

**A principal sees only the telemetry of workspaces/projects its credentials cover.** A viewer in workspace A querying workspace B's usage gets `403 telemetry-scope-denied` — there is no cross-workspace telemetry aggregation UI (platform-level rollups are a platform-admin capability via `platform`-scope bindings, evaluated identically).

- Enforcement point 1 — Core (§5.5): resolves principal + RoleBindings (deny-by-default), forwards the asserted scopes. *(Recorded; the implemented path is the scope set carried by the bearer token itself.)*
- Enforcement point 2 — Lens (authoritative for data): re-validates that every workspace/project filter in the query is contained in the asserted scopes; containment follows the platform scope model (`platform ⊃ workspace ⊃ project ⊃ resource`, the Core design §6.2). Default when a caller has no matching scope: **deny**. Unauthenticated: nothing (no public Lens endpoints — `/healthz`, `/readyz`, and `/metrics` are the only unauthenticated surfaces, on the ops port).
- Oracle-free denial: `403 telemetry-scope-denied` is evaluated before any data-dependent computation and is **byte-identical** whether the named workspace/project exists or has telemetry — scope denial is not a cross-workspace existence oracle.
- Service identities: the internal token class gets only `QueryErrorRate`, release-scoped; the human class gets the full query set on behalf of authenticated principals. Internal calls are **not** an authz bypass — every query carries an explicit scope, and a query without scope is denied.

Reads of audit data are a different API entirely (`/v1/audit`, Core, roles `admin`/`auditor` — the Core design §5.2); Lens grants nothing audit-shaped.

### 7.4 Single-writer enforcement

The single-writer principle ("exactly one writer per store") is enforced mechanically, not by convention:

1. **DB grants:** only Lens components hold `lens_writer` (INSERT + migration DDL). No other component's DB role has any `lens` grant; Lens's role has no grants outside `lens`. `lens_reader` (SELECT-only) is **disabled by default**; when enabled it is denied grant on `lens.span_bodies` and `lens.ingest_credentials` — the two tables an operator must never expose — and its enablement is logged for ops review.
2. **Network:** default-deny NetworkPolicy; store ingress allows store ports from Lens pods only (§9.1).
3. **Verification drill:** a CI/ops drill attempts writes from non-Lens roles and read-side overexposure checks — any success is a release blocker.

*(Recorded hardening: v1.0.0 ships the Lens-owned schema with Lens's own credentials and no reader role at all; the explicit role split, NetworkPolicy, and drill are the recorded path — Implementation status.)*

The `lens_reader` role exists for T3 enterprise data export (BI tools) — but the API is the supported interface; the SQL role bypasses §7.3 authz and is therefore (a) off by default, (b) body-table-excluded, (c) documented as operator-owned risk.

### 7.5 Ingest quotas and rate limits

Lens owns its data-path limits and prefers degradation to exhaustion:

| Limit | Default (chart values) | Behavior on excess |
|---|---|---|
| Per-cluster ingest | 2 000 spans/s, 8 MiB/s (burst 2×) | `429` problem+json `telemetry-quota-exceeded` (OTLP/HTTP) / `RESOURCE_EXHAUSTED` (gRPC) with `Retry-After`; collector persist-queue absorbs bursts |
| Per-workspace ingest | 5 000 spans/s aggregate across clusters | same |
| OTLP message size | 4 MiB | reject `telemetry-schema-rejected` |
| Body size per record | 16 KiB | truncate + flag (never drop the record) |
| Ingest queue/disk | watermark 80% | drop-with-metric (oldest first) — **never** disk exhaustion |
| Query rows / time | 50 000 / 30 s | `429 telemetry-query-budget-exceeded` |
| Query concurrency | 10 per workspace | queued ≤ 2 s then 429 |

Per-pod counters (no shared limiter store, documented ×replicas math). Quotas are static config; sourcing them from Core's quota system is a recorded open question (§11). Human-facing REST is rate-limited at Core's edge; Lens adds only the query guards above.

*(Implemented at v1.0.0: the message/batch bounds — 4 MiB body, 10 000 records or 10 000 spans per export — and the query-side rows/time/concurrency/result guards with truthful `429` dimensions. The per-cluster/per-workspace ingest quota gate and disk-watermark shedding are the recorded path — Implementation status.)*

### 7.6 Lens is not an audit store

Platform amendment A2 splits durable audit: Core owns platform/IAM/orchestration audit (`events.audit_log`), Gate owns policy/approval decision audit (`gate.decisions`) — two independently anchored chains correlated by `request_id`. **Lens is not a third chain and must never become one:**

- `wftctl audit` reads Core's `/v1/audit` (C1); Lens exposes no audit endpoints.
- `lens.deploy_events` and the purge ledger are operational telemetry — no hash chain, no write-ahead ordering, no external anchor, and no audit-shaped read API. They must not be presented (in Console or CLI) as audit history.
- Lens's own mutations (price book, purge, ingest-token lifecycle) are audited **by Core** as proxied C1 requests (write-ahead per the Core design §6.8) — Lens does not self-audit.
- Lens's DB role holds no UPDATE/DELETE beyond purge job paths (`lens_writer` INSERT + DDL; purge executes via bounded mutations, itself ledger-recorded).

Rationale: audit requires guarantees (external anchors, INSERT-only roles) that a high-volume telemetry store would violate by design; conflating them would either weaken audit or cripple telemetry.

### 7.7 RBAC and `secrets: none`

Lens's Kubernetes surface is minimal — **no Kubernetes API access at all**: the chart renders a single ServiceAccount with `automountServiceAccountToken: false` (on the ServiceAccount and the pod spec) and no Roles or RoleBindings, because Lens talks to Postgres and its own listeners only. The DB DSN arrives via `secretKeyRef` (kubelet-resolved) — Lens code never reads Secret objects directly, and no provider keys or other secret material ever reach Lens.

Platform RBAC rows (Core's permission matrix): new actions `telemetry.read` (granted to admin, publisher, deployer, viewer — not auditor, whose charter is audit; not approver) and `telemetry.admin` (workspace admin for own-workspace purge; platform admin for price book and cross-workspace purge).

### 7.8 Threat model

| Threat | Vector | Mitigation |
|---|---|---|
| Info disclosure | Secrets/PII in traces or bodies | §7.2 unconditional credential-shape redaction (full ruleset recorded); bodies opt-in + redacted + capped (recorded); ingest-side leak-suspected drop (recorded) |
| Info disclosure | Cross-tenant telemetry reads | §7.3 dual enforcement (Core assert + Lens re-check); deny-by-default; scope-set scoping |
| Info disclosure | `lens_reader` SQL role abuse | Off by default; body/credential tables excluded; enablement logged (§7.4) |
| Tampering | Cost/pillage of price book to misattribute spend | Platform-admin-only via Core proxy; effective-dated monotonic entries; Core write-ahead audit |
| Tampering | Rewriting stored telemetry | `lens_writer` INSERT-only in practice (purge/retention are the bounded exceptions, ledger-recorded); backups encrypted |
| Spoofing | Forged cluster/workspace attributes inflating quotas or poisoning the rollout-abort signal | Server-side identity stamping (§7.1); client claims overwritten |
| Spoofing/DoS | Compromised pod in cluster X fabricates well-formed telemetry under X's identity (quota theft; poisoned `QueryErrorRate`) | Residual accepted for v1.0.0 (producers are untrusted content sources; quotas bound volume); the Fleet abort gate must corroborate an error-rate signal with Ready-regression from the control stream before aborting |
| DoS | Ingest flood, disk exhaustion | §7.5 quotas + drop-with-metric + watermarks; 429 with Retry-After (quota gate recorded) |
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

The v1.0.0 suite covers the contract-fixture pin, the store integration suite (testcontainers Postgres), and per-package unit tests; the table records the full strategy as subsystems land.

## 9. Deployment and operations

### 9.1 Packaging, ports, and topology

- **Packaging:** the `weftplane-lens` chart (installable standalone; umbrella default) — one Deployment running the `lens` binary with the `lens-ingest` (4318/4317/8081) and `lens-api` (9443) Services in front, a single token Secret with fail-guards on every token-bearing reference, and `automountServiceAccountToken: false`. The recorded `weftplane-lens-collector` chart (user-cluster DaemonSet, T2+) ships separately. Images `ghcr.io/weftplane/weftplane-lens`, multi-arch; cosign signing is recorded but not shipped at v1.0.1 — there is no published cosign/SBOM verification story for the released images.
- **Ports:** 4317 OTLP/gRPC, 4318 OTLP/HTTP + usage-v1 (ingest), 9443 ConnectRPC (query), 8081 ops (`/healthz`, `/readyz`, `/metrics`).
- **Config:** env + `secretKeyRef` only — `LENS_DATABASE_URL` (Postgres DSN; the `lens` schema, expand-only embedded migrations apply at boot), `LENS_INGEST_TOKENS`, `LENS_OTLP_BINDINGS`, `LENS_QUERY_TOKENS`, `LENS_CURSOR_KEY`. Fail-closed rules: no DSN or no ingest token ⇒ exit 1; no query tokens ⇒ the 9443 listener never opens (ingest stays up); a malformed token payload or a cursor key < 32 chars ⇒ exit 1.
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

Emitted at v1.0.0 (ops port `:8081/metrics`, Prometheus text format, plus the standard Go runtime collectors):

- `lens_ingest_usage_accepted_total`, `lens_ingest_usage_duplicates_total`, `lens_ingest_reject_total{reason}` — usage-v1 ingest (§5.2)
- `lens_ingest_spans_accepted_total`, `lens_ingest_spans_duplicates_total`, `lens_ingest_spans_rejected_total{reason}`, `lens_ingest_spans_resource_truncated_total` — OTLP spans (§5.1)
- `lens_ingest_unbound_token_total{transport}` — refused ingest bearers, by transport (`http`/`grpc`); refusals log a token fingerprint, never token material
- `lens_ingest_schema_rejected_total{version}` — records dropped for an unsupported schema major (§5.1)
- `lens_redaction_hits_total{field}` — redaction density by field (§7.2)

Recorded series for the scaling/hardening path — ingest lag, quota/drop counters, event-consumer lag, query latency, purge and canary counters (§3.3, §7.5) — follow the same `lens_` prefix conventions once those subsystems land. Alarms at v1.0.0: rejection spikes (`lens_ingest_reject_total`, `lens_ingest_spans_rejected_total`), unbound-token refusals, store-unavailability (`/readyz`), and duplicate-rate anomalies; the recorded alarm set (lag p95 > 10 s, canary hits > 0, purge failures) applies when those series exist.

### 9.4 Air-gapped operation

Per the platform air-gap requirement, Lens functions with **zero external egress** (the only allowed egress in any topology is the LLM providers via Gateway — never Lens):

- The price book is static/seeded — no external pricing lookup, ever.
- Collector **local mode**: the DaemonSet buffers to `file_storage` on a hostPath/PVC and forwards to the in-cluster or management `lens-ingest` when reachable; nothing leaves the air-gapped estate.
- The store is in-cluster (T0/T1) or customer-managed (T3); no telemetry SaaS calls, no license phones-home.
- Ingest tokens are provisioned locally (chart Secret / platform-provisioned Secret); no external CA dependency for the token path.

## 10. Risks

| # | Risk | Impact | Mitigation |
|---|---|---|---|
| 1 | Gateway metering-attribute contract drifts | Ingest rejects or mis-attributes producer data | Versioned schema + fixtures frozen (`api/schemas/usage-v1.json` + `api/fixtures/`); unknown-major drop-with-metric keeps the pipeline alive; the fixture package gates Gateway CI both ways |
| 2 | 5% reconciliation criterion fails (estimation drift, missing attrs) | Attribution trust lost | Required-attribute enforcement at ingest; provider-reported precedence (§5.3); the reconciliation view isolates the delta source; invoice import (§11) as arbiter |
| 3 | Single-node store operational burden for T0/T1 users | Support drag | Pinned version, embedded defaults that just work, externalization documented; restore drills |
| 4 | Purge mutations stall merges (mutation queue starvation) | GDPR deletes lag or ingest degrades | Batched lightweight deletes, partition-drop fast path, mutation-backlog alarm, size-bounded jobs (§5.7) |
| 5 | Dual emission (agent + Gateway) double-counts spend | Attribution inflation, trust loss | Dedup keys + precedence (§5.3) with dedicated test-suite rows |
| 6 | `lens_reader` enabled in the field exposes bodies/metadata | Tenant data leak | Off by default, excluded tables hard-denied, enablement logged (§7.4) |
| 7 | Capacity model off by an order of magnitude (adoption spike) | Lag SLO breach | §9.2 rules of thumb + load suite; horizontal scaling; quotas degrade gracefully before the store does (§7.5) |
| 8 | Store version churn (JSON/lightweight-delete features) | DDL or purge breaks | Pin + §11; the DDL sketch uses conservative types |

## 11. Open questions

| # | Question | Owner | Target |
|---|---|---|---|
| 1 | **Core-side carries:** the internal event-stream endpoint (§3.3), the C1 proxy routes (§5.5), the `telemetry.read`/`telemetry.admin` permission-matrix rows (§7.7), and `workspace.settings.telemetry` (store_bodies + retention tier, §4.3) | Core owners | next minor |
| 2 | **Budget spend read-back:** if Gateway budget enforcement needs spend-to-date from a store, which service serves it? Lens is *not* on the enforcement path (§7.6); a read-back contract would be a new C-index addition. | Gateway owners + platform | post-v1.0.0 |
| 3 | **Fleet rollout-abort consumption of `QueryErrorRate`** (platform §10): adopt the internal endpoint or define a Fleet-owned signal? The method is internal-class-only and unreachable to dev bearer tokens until mTLS identities land (§5.4, §7.1). | Fleet owners | post-v1.0.0 |
| 4 | **Console deep-link + UI labeling:** `wftctl dashboard --link` token format/lifetime; guarantee dashboards label deploy events as telemetry (not audit, §7.6) | Console + CLI owners | next minor |
| 5 | **Invoice import format** (per-provider CSV → invoice-source rows) for the reconciliation arbiter | Lens owners | post-v1.0.0 |
| 6 | **Dynamic ingest quotas** sourced from Core's quota system vs static chart config | Lens + Core owners | post-v1.0.0 |
| 7 | **Tail sampling / trace-volume controls** for high-volume fleets (policy shape, who owns the policy) | Lens owners | post-v1.0.0 |
| 8 | **Store pin for the scaling path:** ClickHouse version with lightweight deletes + JSON type; Keeper/replication layout for T3 | Lens owners | when T3 scale demands |
| 9 | **Multi-currency** price book (conversion, display) | Lens owners | post-v1.0.0 |

The producer-side metering binding (the C8/C9 seam) is **resolved**: the Gateway's frozen `usage-v1` record (`api/schemas/usage-v1.json`, fixture-pinned) is the binding, and §5.1 fixes what Lens requires of OTel spans.

## 12. Design decisions

| Decision | Rationale | Alternatives |
|---|---|---|
| **Postgres `lens` schema at v1.0.0** (`usage_records`, `spans`, `price_book`, `deploy_events`, unified `token_usage` view; pgx; embedded expand-only migrations) — the §4.2 ClickHouse DDL is the recorded scaling path for high-volume topologies. | Operational simplicity at the scale v1.0.0 serves; the DDL sketch stays as the scaling blueprint with conservative types | ClickHouse from day one (rejected: ops burden for T0/T1 users); wide OTel fork (`otel-*` tables, rejected: attribution columns become slow JSON paths) |
| **Native OTLP receivers at v1.0.0** (4317 gRPC / 4318 HTTP); the custom Collector distribution and the user-cluster DaemonSet chart are the recorded T2+ evolution. | One binary, no distro supply chain; the pipeline shape (auth → redact → validate → stamp → write-through) is preserved | Hand-rolled OTLP server without the pipeline ordering (rejected: re-implements retry/batch badly); vendor distribution (rejected: supply chain) |
| **Versioned ingestion schema** (`weftplane.ingest.schema_version` / `usage_schema_version`; fixtures published per major); additive within a major, breaking changes bump it; unknown majors drop-with-metric and the producer re-emits (dedup makes re-emission a no-op). | Producer-independent evolution (Gateway, runtimes); keeps the pipeline alive across version skew | Reject-all-unknown (fragile cross-repo upgrade); no versioning (schema drift breaks silently) |
| **usage-v1 ack semantics: write-through before 2xx, per-record rejects ride the ack** (never fail the batch — a producer's zero-loss outbox would poison-retry a 4xx); canonical-hash dedup (unique index + insert-if-absent) makes redelivery a no-op. | 202 means durably persisted, crash windows are safe, and the emitter's retry loop stays healthy | Fail-the-batch on first bad record (rejected: poison-retry); ack-before-persist (rejected: 2xx would lie) |
| **Dedup via matching key + precedence** — provider-reported usage records over estimated records and `llm.call` spans, ties by ingest time; loser rows retained (estimation audit), excluded from the winning projection. | The Gateway observes provider responses; agent instrumentation may estimate; estimation quality stays auditable | Drop agent spans on conflict (loses estimation telemetry); last-write-wins (non-deterministic) |
| **Redaction: credential-shaped material unconditional everywhere**; bodies opt-in per workspace, redacted + capped + tier-TTL'd (recorded); metadata always stored. | "Never stored raw" made mechanical; verification is testable | Redact-at-query-time (bodies at rest stay raw — violates the storage-side spec); global opt-in (weakens tenancy) |
| **Retention: fixed TTL tiers per table + per-workspace body tiers (max 30 d); purge = batched deletes, bodies first, count-verified, ledgered** (§4.3, §5.7 — recorded). | Retention limits + GDPR-style delete without exotic infra | `ALTER DELETE` only (queue starvation risk); no verification (silent partial deletes) |
| **Price book: effective-dated rows, platform-admin-managed via the Core-proxied API, USD at v1.0.0, no retroactive re-pricing** (explicit re-price job only). | Money as integers; history-preserving; auditable via Core write-ahead audit | Config-file price book (no history); retroactive recompute (silent cost rewrites) |
| **All human reads via the Core proxy** (§5.5); `lens_reader` SELECT role off by default, body/credential tables excluded (§7.4). The implemented surface is the direct scope-set bearer API. | Central authz + audit; a SQL escape hatch without tenant-scope enforcement is a footgun | Console→Lens direct (violates the proxy rule); always-on reader role |
| **Bearer ingest auth everywhere** — one mechanism, no cert ceremony; constant-time digest compare; per-cluster OTLP bindings stamp identity server-side. | Simple to operate T0–T3; mTLS identity classes are post-v1.0.0 hardening (§7.1) | mTLS-only ingest (rejected for v1.0.0: cert ceremony across every topology); trusting client identity claims (rejected: spoofed cross-cluster telemetry) |
| **Lens is not an audit store** (§7.6): `wftctl audit` reads Core C1; `deploy_events`/the purge ledger are telemetry; Lens mutations are audited by Core. | Audit requires guarantees (external anchors, INSERT-only roles) incompatible with telemetry volume | A third audit chain in Lens (dilutes anchors, wrong store) |
| **Ingest limits: batch/message bounds + query-side guards implemented; per-cluster/workspace quota gates and disk-watermark shedding recorded** (§7.5) with RFC 9457 `429` + Retry-After and drop-with-metric on the recorded path. | Prefer degradation to exhaustion; truthful refusal dimensions | Reject-all (availability loss); buffer-forever (disk death) |
| **Lens serves no enforcement-path reads** — budget/quotas stay Gate/Gateway; Lens is post-hoc analytics; a spend read-back would be a new contract (§11). | Keeps telemetry off the data-path critical path; the lag SLO is analytics-grade, not enforcement-grade | Serve spend-to-date (p99 enforcement would inherit ingest lag; fail-closed coupling) |
