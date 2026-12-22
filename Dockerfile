# Multi-stage CPU-only production image (python:3.12-slim)
# Requirements compiled inside python:3.12-slim with uv:
#   docker run --rm --platform linux/amd64 -v "$PWD:/app" -w /app python:3.12-slim bash -c \
#     "pip install --quiet --no-cache-dir uv && \
#      uv pip compile --python-version 3.12 --generate-hashes --torch-backend cpu \
#      -o requirements.lock pyproject.toml"

FROM python:3.12-slim AS builder

ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

WORKDIR /build
COPY pyproject.toml README.md requirements.lock ./
COPY src ./src
COPY scripts ./scripts

# Using --extra-index-url is safe here because --require-hashes --no-deps
# rejects any artifact whose SHA-256 hash is not explicitly listed in requirements.lock.
RUN pip install --require-hashes --no-deps --default-timeout=120 --retries 5 \
        --extra-index-url https://download.pytorch.org/whl/cpu \
        -r requirements.lock \
    && pip install --no-deps . \
    && pip check \
    && python -c "import memory_engine; p = memory_engine.__file__; print('Installed:', p); assert '/build/src' not in p and '/app/src' not in p, f'Unexpected editable path: {p}'"

FROM builder AS test

COPY tests ./tests
COPY monitoring ./monitoring
COPY requirements-dev.lock ./
# Using --extra-index-url is safe here because --require-hashes --no-deps
# rejects any artifact whose SHA-256 hash is not explicitly listed in requirements-dev.lock.
RUN pip install --require-hashes --no-deps --default-timeout=120 --retries 5 \
        --extra-index-url https://download.pytorch.org/whl/cpu \
        -r requirements-dev.lock \
    && pip check \
    && python -c "import memory_engine; p = memory_engine.__file__; print('Test target:', p); assert '/build/src' not in p and '/app/src' not in p, f'Unexpected editable path: {p}'"

CMD ["python", "-m", "pytest", "tests/", "-q"]

FROM python:3.12-slim AS runtime

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PATH="/opt/venv/bin:$PATH" \
    MEMORY_DATA_DIR=/app/.memory_data \
    MEMORY_INDEXING_ENABLED=true \
    MEMORY_INDEX_BACKEND=embedded \
    MEMORY_WARM_EMBEDDINGS_ON_STARTUP=true \
    HF_HOME=/app/.hf_cache

RUN addgroup --system --gid 10001 appgroup \
    && adduser --system --uid 10001 --gid 10001 --no-create-home appuser

COPY --from=builder /opt/venv /opt/venv

# Pre-download pinned embedding model as root into HF_HOME, then chown to appuser.
RUN mkdir -p /app/.memory_data /app/.hf_cache \
    && python -c "from memory_engine.storage.embeddings import EmbeddingService; EmbeddingService().embed('warmup')" \
    && chown -R appuser:appgroup /app/.memory_data /app/.hf_cache

# Prevent any outbound Hugging Face downloads at runtime.
ENV HF_HUB_OFFLINE=1 \
    TRANSFORMERS_OFFLINE=1

USER appuser

EXPOSE 8000

HEALTHCHECK --interval=30s --timeout=5s --start-period=30s --retries=3 \
    CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/ready', timeout=3)"

CMD ["python", "-m", "memory_engine.api.entrypoint", "--host", "0.0.0.0", "--port", "8000", "--timeout-graceful-shutdown", "15"]
