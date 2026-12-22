# Operations Guide

## Dependency Lockfile Management

The repository keeps fully pinned, SHA-256-hashed lockfiles for Python 3.12 (`linux/amd64` baseline, CPU-only PyTorch):

- `requirements.lock` — runtime dependencies (`[project.dependencies]`)
- `requirements-dev.lock` — runtime + test/audit dependencies (`[project.optional-dependencies].dev`)
- `LOCK_DATE` — RFC 3339 cutoff timestamp passed to `uv pip compile --exclude-newer` so regeneration is reproducible

### Gating vs. Non-Gating CI Checks

| Workflow | Trigger | Purpose | Blocks Merges? |
| --- | --- | --- | --- |
| `.github/workflows/ci.yml` (`lock`) | Push / PR | Seeds `uv pip compile` with the committed locks and passes `--exclude-newer` from `LOCK_DATE`, verifying the committed locks satisfy `pyproject.toml` with no drift | Yes |
| `.github/workflows/ci.yml` (`test-container`) | Push / PR | Builds the Docker image with `pip install --require-hashes --no-deps`, runs `pip check`, runs pytest in `test`, and smoke-tests `runtime` | Yes |
| `.github/workflows/ci.yml` (`security`) | Push / PR | Runs `gitleaks` over full history and `pip-audit --no-deps --disable-pip -r requirements.lock` | Yes |
| `.github/workflows/lock-upgrade.yml` | Weekly (Mon 06:00 UTC) & `workflow_dispatch` | Regenerates locks with `--upgrade`, checks for GPU packages, runs the full pytest suite in Docker + `pip-audit`, and uploads artifacts | No |

### When to Refresh

- **After editing `pyproject.toml` (pin-preserving refresh):** keep existing versions and `LOCK_DATE`, resolving only what changed in `pyproject.toml`.
- **On a deliberate upgrade cadence (weekly/monthly) or for a security advisory (`pip-audit` finding):** use the non-gating `lock-upgrade.yml` workflow or run an explicit `--upgrade` locally and advance `LOCK_DATE`.

### Exact Commands

#### 1. Pin-preserving refresh (after changing `pyproject.toml`)

```bash
LOCK_DATE=$(tr -d '[:space:]' < LOCK_DATE)
docker run --rm --platform linux/amd64 -v "$PWD:/app" -w /app python:3.12-slim bash -c \
  "set -euo pipefail && \
   pip install --quiet --no-cache-dir uv && \
   uv pip compile --python-version 3.12 --generate-hashes --torch-backend cpu \
     --exclude-newer '$LOCK_DATE' -o /app/requirements.lock pyproject.toml && \
   uv pip compile --python-version 3.12 --generate-hashes --torch-backend cpu --extra dev \
     --exclude-newer '$LOCK_DATE' -o /app/requirements-dev.lock pyproject.toml"
```

#### 2. Deliberate upgrade (via CI artifact — recommended)

1. Trigger **Lock Upgrade (non-gating)** manually in GitHub Actions (or open the latest Monday scheduled run).
2. Confirm the `test` suite and `pip-audit` passed in the workflow logs.
3. Download and apply the `linux/amd64` artifacts:
   ```bash
   gh run download <run-id> -n upgraded-locks-linux-amd64 -D /tmp/upgraded-locks
   cp /tmp/upgraded-locks/requirements.lock requirements.lock
   cp /tmp/upgraded-locks/requirements-dev.lock requirements-dev.lock
   cp /tmp/upgraded-locks/LOCK_DATE.upgraded LOCK_DATE
   ```

#### 3. Deliberate upgrade (locally)

```bash
NEW_LOCK_DATE=$(date -u +%Y-%m-%dT%H:%M:%SZ)
echo "$NEW_LOCK_DATE" > LOCK_DATE
docker run --rm --platform linux/amd64 -v "$PWD:/app" -w /app python:3.12-slim bash -c \
  "set -euo pipefail && \
   pip install --quiet --no-cache-dir uv && \
   uv pip compile --python-version 3.12 --generate-hashes --upgrade --torch-backend cpu \
     --exclude-newer '$NEW_LOCK_DATE' -o /app/requirements.lock pyproject.toml && \
   uv pip compile --python-version 3.12 --generate-hashes --upgrade --torch-backend cpu --extra dev \
     --exclude-newer '$NEW_LOCK_DATE' -o /app/requirements-dev.lock pyproject.toml"
```

### How to Review the Diff

Before committing any lockfile change, inspect version changes without `--hash` noise:

```bash
git diff requirements.lock requirements-dev.lock | grep -E '^[+-]' | grep -v -- '--hash='
```

Check specifically for:

1. **New packages:** verify every newly introduced dependency is expected and comes from a legitimate source (`# via ...` comments show why it was pulled in).
2. **Major version bumps:** read release notes for any `X.y.z` -> `(X+1).0.0` change before merging; watch especially for `fastapi`, `pydantic`, `qdrant-client`, `falkordb`, `google-genai`, `torch`, and `transformers`.
3. **Accidental GPU packages:** confirm no `nvidia-*` or `cuda-*` packages appeared (the image is CPU-only):
   ```bash
   grep -iE '^(nvidia-|cuda-)' requirements.lock requirements-dev.lock || echo "OK: CPU-only"
   ```
4. **CPU-only torch pin:** confirm `torch==...+cpu` is still pinned (not the default PyPI CUDA build).
5. **Security:** run `pip-audit --no-deps --disable-pip -r requirements.lock` before opening the PR.

## Single-Process Guard (`.api.lock`)

Because `MetricsRegistry`, `RateLimiter`, and background workers live in-process, the API acquires an exclusive non-blocking `flock` on `<MEMORY_DATA_DIR>/.api.lock` at startup and refuses to start if another API process holds it.

- **Entrypoint validation:** `python -m memory_engine.api.entrypoint` validates `WEB_CONCURRENCY`/`UVICORN_WORKERS` and production secrets *before* starting uvicorn so the container exits `1` (uvicorn's multiprocessing supervisor otherwise exits `0` when child workers fail startup).
- **Network filesystem caveat:** `flock` is not reliable on NFS/SMB/EFS; run `MEMORY_DATA_DIR` on local POSIX storage.
- **Rolling deploys:** always use **stop-first** ordering so the previous instance releases `.api.lock` before the replacement starts.
