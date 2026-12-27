# Contributing

## Development Setup
```bash
python3.12 -m venv .venv
source .venv/bin/activate
pip install --extra-index-url https://download.pytorch.org/whl/cpu -e ".[dev]"
```

## Running Tests
Use the same command CI runs:
```bash
pytest tests/ -rs -q
```

## Ground Rules
- Preserve core invariants: SQLite is the single source of truth; JEV only recommends; history is preserved (`ACTIVE -> SUPERSEDED -> ARCHIVED`); evidence precedes memory; retrieved memories are untrusted data.
- Never commit secrets or `.memory_data/`.
- One small conventional commit per task; update `docs/openapi.json` if API schemas change.
- Run `python scripts/gen_ci_alerts.py` if you modify `monitoring/alerts.yml`.
- See [docs/OPERATIONS.md](docs/OPERATIONS.md) for lockfile refresh procedures.
