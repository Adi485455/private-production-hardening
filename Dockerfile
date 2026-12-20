FROM python:3.12-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    MEMORY_DATA_DIR=/app/.memory_data \
    MEMORY_INDEXING_ENABLED=true \
    MEMORY_INDEX_BACKEND=embedded \
    HF_HOME=/app/.hf_cache

RUN addgroup --system --gid 10001 appgroup \
    && adduser --system --uid 10001 --gid 10001 --no-create-home appuser

COPY pyproject.toml README.md requirements.lock ./
COPY src ./src
COPY scripts ./scripts

RUN pip install --no-cache-dir --require-hashes -r requirements.lock \
    && pip install --no-cache-dir --no-deps -e . \
    && mkdir -p /app/.memory_data /app/.hf_cache \
    && python -c "from memory_engine.storage.embeddings import EmbeddingService; EmbeddingService().embed('warmup')" \
    && chown -R appuser:appgroup /app/.memory_data /app/.hf_cache

USER appuser

EXPOSE 8000

CMD ["uvicorn", "memory_engine.api.app:app", "--host", "0.0.0.0", "--port", "8000", "--timeout-graceful-shutdown", "15"]
