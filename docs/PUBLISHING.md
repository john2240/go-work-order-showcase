# Publishing Checklist

The working directory is intentionally not tied to an inferred GitHub account. Complete these repository-owner-specific steps before the first push.

## 1. Set The Module Path

Create an empty GitHub repository, then run:

```bash
./scripts/rename-module.sh github.com/<owner>/go-work-order-showcase
```

This updates Go imports, GitHub links, issue contact links, and changelog comparison links. Verify that the old placeholder no longer appears:

```bash
rg 'github[.]com/showcase/'
```

## 2. Initialize And Push

```bash
git init -b main
git add .
git commit -m "chore: publish initial work-order showcase"
git remote add origin git@github.com:<owner>/go-work-order-showcase.git
git push -u origin main
```

Review staged files before committing. Do not add `.env`, `bin/`, database volumes, credentials, or production benchmark data.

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
