# Security Policy

## Reporting a vulnerability

Do **not** open a public GitHub issue for a suspected vulnerability.

Use GitHub's private vulnerability reporting on this repository:

1. Go to the **Security** tab of this repository.
2. Click **Report a vulnerability** (or open
   `https://github.com/weftplane/weftplane-lens/security/advisories/new`).

Please include a description of the issue, the affected version or commit,
and any reproduction steps or proof of concept. You will be credited as the
reporter unless you ask otherwise.

## Scope

- Code in this repository and its released container images and Helm chart.
- `internal/ingest` — the usage-v1 receiver (auth, validation, ack
  semantics). Auth or validation bypasses are critical.
- `internal/store` — the single-writer Postgres boundary. Any write path
  reachable by a non-Lens principal is critical.
- `internal/redact` — the storage-side redaction ruleset (design §7.2).
  Credential-shaped material reaching the store unredacted is critical.
- Vulnerabilities in the overall platform design should be raised against
  the design documentation in the main
  [weftplane](https://github.com/weftplane/weftplane) repository rather
  than this tracker.

We respond to reports and coordinate a fix and disclosure timeline with the
reporter. Please keep details private until a fix is released.

## Hardening boundaries

- The ingest endpoint fails closed without a configured token.
- Lens holds no secret material (no provider keys). Its ServiceAccount
  mounts no token and holds no Kubernetes permissions; the DB DSN arrives
  via `secretKeyRef`.
- Lens is not an audit store and serves no enforcement-path reads
  (design §7.6).
