# ADR-0003: Per-Tenant ObjectStore Directory Prefix

## Status
Accepted (Phase 2 Hardening)

## Context
Previously, `ObjectStore` stored all evidence blobs under `<root>/<sha256[:2]>/<sha256[2:]>` regardless of tenant. Sharing blob paths across tenants couples tenant lifecycles and complicates audited hard erasure (Phase 3), where deleting Tenant A's blobs must never risk touching Tenant B's identical content.

## Decision
1. **Per-tenant prefix:** Store blobs at `<root>/<tenant_id>/<sha256[:2]>/<sha256[2:]>`, validating `tenant_id` against `^[A-Za-z0-9._-]{1,128}$` (default `"default"`).
2. **Automatic legacy migration:** On `ObjectStore.__init__`, any legacy `<root>/<2hex>/<62hex>` directories are moved atomically into `<root>/default/<2hex>/<62hex>`.
3. **Tradeoff:** Identical evidence bytes across two tenants are stored twice on disk (small storage cost in exchange for strict tenant isolation and O(1) per-tenant directory erasure).
