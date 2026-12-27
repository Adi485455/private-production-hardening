# Security Policy

## Reporting a Vulnerability
Do **not** open a public GitHub issue for security vulnerabilities.
Report suspected vulnerabilities privately to the repository maintainer via GitHub Security Advisories (private vulnerability reporting) or direct maintainer contact, including:
- Affected version / commit SHA
- Reproduction steps and impact
- Any suggested mitigation

## Security Baseline
- API keys are stored as salted HMAC-SHA256 hashes (pepper via `MEMORY_KEY_PEPPER`, required in production).
- Never commit `.env`, real API keys, or `.memory_data/`.
- `gitleaks`, `pip-audit`, and `Trivy` run in `.github/workflows/ci.yml`.
- Production mode (`MEMORY_ENV=production`) disables `/docs`, `/openapi.json`, and `MEMORY_CHAT_PROVIDER=stub`, enforces single-process operation, and requires strong secrets.
- See [docs/THREAT_MODEL.md](docs/THREAT_MODEL.md) for the STRIDE threat model.
