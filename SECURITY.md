# Security Policy

## Supported Versions

Security fixes are provided for the latest release on the `main` branch.

| Version | Supported |
| --- | --- |
| Latest release | Yes |
| Older releases | No |

## Reporting a Vulnerability

Do not open a public issue for a suspected vulnerability. Use GitHub Private Vulnerability Reporting from the repository's **Security** tab and include:

- affected version or commit;
- reproduction steps or proof of concept;
- expected security impact;
- suggested remediation, if available.

Do not include real credentials, customer data, or production connection strings. Maintainers should acknowledge a complete report within seven days and coordinate disclosure after a fix is available.

## Security Scope

This showcase does not implement authentication or authorization and must not be exposed as a public production API without an appropriate identity layer. The Compose credentials and non-TLS connections are for localhost development only. Production guidance is listed in [docs/CONFIGURATION.md](docs/CONFIGURATION.md).
