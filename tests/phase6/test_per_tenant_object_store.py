"""Tests for per-tenant ObjectStore prefix isolation and legacy layout migration."""

from memory_engine.storage.object_store import ObjectStore


def test_identical_content_two_tenants_yields_two_independent_objects(tmp_path):
    store = ObjectStore(tmp_path / "objects")
    payload = b"Identical confidential evidence bytes"

    h1 = store.put(payload, tenant_id="tenant_a")
    h2 = store.put(payload, tenant_id="tenant_b")
    assert h1 == h2

    p1 = store._path_for(h1, tenant_id="tenant_a")
    p2 = store._path_for(h2, tenant_id="tenant_b")
    assert p1 != p2
    assert p1.exists() and p2.exists()

    # Removing tenant_a's object does not affect tenant_b
    p1.unlink()
    assert not store.exists(h1, tenant_id="tenant_a")
    assert store.exists(h2, tenant_id="tenant_b")
    assert store.get(h2, tenant_id="tenant_b") == payload


def test_legacy_root_objects_migrate_to_default_tenant(tmp_path):
    root = tmp_path / "objects"
    payload = b"Legacy pre-tenancy evidence"
    digest = ObjectStore.content_hash(payload)
    legacy_dir = root / digest[:2]
    legacy_dir.mkdir(parents=True, exist_ok=True)
    legacy_file = legacy_dir / digest[2:]
    legacy_file.write_bytes(payload)

    store = ObjectStore(root)
    assert not legacy_file.exists()
    assert store.exists(digest, tenant_id="default")
    assert store.get(digest, tenant_id="default") == payload
