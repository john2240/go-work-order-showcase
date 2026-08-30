# Publishing Checklist

The canonical module and repository are `github.com/john2240/go-work-order-showcase`. Complete these checks before the first public code push.

## 1. Verify Repository Identity

```bash
go list -m
git remote -v
rg 'github[.]com/<owner>|github[.]com/showcase/'
```

The first command must print `github.com/john2240/go-work-order-showcase`, the remote must point to the intended public repository, and the placeholder search must return no matches. A fork published under another owner can run:

```bash
./scripts/rename-module.sh github.com/<owner>/go-work-order-showcase
```

## 2. Review And Push

```bash
git status --short
git diff --check
git diff --cached
go test ./...
go vet ./...
govulncheck ./...
git push -u origin main
```

Review every staged file before committing and pushing. Confirm that both README files are tracked and that the shell scripts retain mode `100755`. Do not add `.env`, `bin/`, database volumes, credentials, or private production benchmark data.

## 3. Repository Settings

Enable:

- Issues and Discussions;
- Private Vulnerability Reporting;
- Dependabot alerts and security updates;
- secret scanning and push protection;
- branch protection for `main` requiring all CI jobs and one review;
- automatic deletion of merged branches.

Set repository topics such as `golang`, `postgresql`, `rabbitmq`, `transactional-outbox`, `optimistic-locking`, `prometheus`, and `opentelemetry`.

## 4. First Release

After CI passes and `CHANGELOG.md` is accurate:

```bash
git tag -s v0.1.0 -m "v0.1.0"
git push origin v0.1.0
```

The release workflow builds Linux and macOS archives for amd64 and arm64, generates SHA-256 checksums, and creates the GitHub release. Use an annotated unsigned tag only when signed tags are not configured.
