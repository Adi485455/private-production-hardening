# API Reference

The authoritative, CI-checked OpenAPI 3.1 schema is committed at [openapi.json](openapi.json) (`28` paths).

## Versioning Policy
- `/v1` is stable: additive changes only (new optional fields or endpoints).
- Breaking changes require a new version prefix and deprecation notice in `CHANGELOG.md`.

## Authentication & Security
- Pass `X-API-Key: <key>` on all `/v1/*` endpoints when auth is enabled (`MEMORY_API_KEYS` or DB-backed keys).
- `/health` and `/ready` are public.
- `/metrics` requires `MEMORY_METRICS_TOKEN` (`X-Metrics-Token` or `Authorization: Bearer`) or an authenticated `platform_admin` key.
- `/docs` and `/openapi.json` are disabled when `MEMORY_ENV=production`.
- Mutating endpoints support `Idempotency-Key` (tenant + method + path scoped).

## Regenerating `docs/openapi.json`
```bash
MEMORY_ENV=development MEMORY_INDEXING_ENABLED=false MEMORY_WARM_EMBEDDINGS_ON_STARTUP=false \
  python -c "import json; from memory_engine.api.app import app; open('docs/openapi.json','w').write(json.dumps(app.openapi(), indent=2, sort_keys=True)+'\n')"
```
CI (`quality` job in `.github/workflows/ci.yml`) fails if `docs/openapi.json` drifts from `app.openapi()`.
