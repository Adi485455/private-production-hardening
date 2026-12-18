FROM python:3.12-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    MEMORY_DATA_DIR=/app/.memory_data \
    MEMORY_INDEXING_ENABLED=true \
    MEMORY_INDEX_BACKEND=embedded

RUN addgroup --system --gid 10001 appgroup \
    && adduser --system --uid 10001 --gid 10001 --no-create-home appuser

COPY pyproject.toml README.md requirements.lock ./
COPY src ./src
COPY scripts ./scripts

RUN pip install --no-cache-dir -e . httpx \
    && mkdir -p /app/.memory_data \
    && chown -R appuser:appgroup /app/.memory_data

USER appuser

EXPOSE 8000

CMD ["uvicorn", "memory_engine.api.app:app", "--host", "0.0.0.0", "--port", "8000"]
