# Contributing to weftplane-lens

Thank you for your interest in contributing. This repository is part of the
[Weftplane](https://github.com/weftplane/weftplane) platform.

## Commit messages

This project follows [Conventional Commits](https://www.conventionalcommits.org/):

```
<type>(<optional scope>)!: <description>
```

Types: `feat`, `fix`, `docs`, `chore`, `refactor`, `test`, `ci`, `build`,
`perf`, `revert`. A `!` or a `BREAKING CHANGE:` footer marks a breaking
change.

Every commit must carry a `Signed-off-by` trailer (DCO):

```
git commit -s
```

CI rejects commits without it. The exact trailer format is enforced by the
commit-lint job (`Signed-off-by: vs <vchauhan1@users.noreply.github.com>`).

## Development

```
go build ./...
go vet ./...
go test ./...
```

The Postgres integration suite uses testcontainers and skips cleanly when
no Docker daemon is reachable; run `go test -v ./...` and confirm the
store rows read PASS (not silent SKIP) before pushing store changes.

## Pull requests

- Keep PRs scoped; describe the contract change if any.
- `api/schemas/usage-v1.json` is the frozen producer contract, pinned by
  the fixture suite in `api/fixtures/usage-v1/` — changes are breaking by
  definition and require maintainer sign-off.
- Security-relevant changes (auth, redaction, store boundaries) get a
  security review before merge.
