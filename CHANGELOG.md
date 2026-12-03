# weftplane-lens — v1.0.0 (2026-11-27)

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
