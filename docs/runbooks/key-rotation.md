# Runbook: API Key Rotation

## Procedure
1. Rotate via admin API (requires `tenant_admin` for own tenant or `platform_admin`):
   `POST /v1/admin/keys/{key_id}/rotate`
2. Distribute the returned `raw_key` (shown once) to the client via a secret manager.
3. Confirm old key immediately returns `401`.
4. Verify the rotation entry in `GET /v1/admin/audit` (`action="key.rotate"`).
5. For emergency revocation without issuing a replacement: `POST /v1/admin/keys/{key_id}/revoke`.
