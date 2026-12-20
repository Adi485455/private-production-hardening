# Runbook: Provider Outage (Gemini / Groq / TypeSafe / Qdrant / FalkorDB)

## Expected Behavior
- **Qdrant / Embeddings down:** `RetrievalEngine` degrades to `retrieval_mode="lexical"`.
- **FalkorDB down:** `RetrievalEngine` degrades to `retrieval_mode="vector_only"`.
- **Gemini / TypeSafe JEV down or circuit open:** Falls back to deterministic JEV.
- **Chat LLM down or circuit open:** `POST /v1/chat` returns `503` with `error_code="provider_unavailable"` or `"circuit_open"` + `Retry-After`.

## Procedure
1. Check `degraded_reasons` in API responses and `GET /metrics` (`circuit_breaker_state_changes_total`).
2. Confirm the provider's status page or switch `MEMORY_CHAT_PROVIDER` / `MEMORY_JEV_PROVIDER` via config.
3. Once upstream recovers, breakers transition `open -> half_open -> closed` automatically after `MEMORY_CB_RECOVERY_SECONDS`.
