"""Admin CLI for creating, listing, rotating, and revoking salted-hash API keys."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

from memory_engine.api.keys import ApiKeyStore


def _default_db_path() -> Path:
    data_dir = Path(os.environ.get("MEMORY_DATA_DIR", ".memory_data")).resolve()
    return data_dir / "memories.sqlite3"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Manage Cognitive Memory Engine API keys"
    )
    parser.add_argument(
        "--db",
        default=None,
        help="Path to SQLite DB (default: MEMORY_DATA_DIR/memories.sqlite3)",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    c = sub.add_parser("create", help="Create a new API key")
    c.add_argument("--tenant", required=True)
    c.add_argument("--name", required=True)
    c.add_argument(
        "--scopes", default="read,write", help="Comma-separated: read,write,admin"
    )

    l = sub.add_parser("list", help="List API keys")
    l.add_argument("--tenant", default=None)

    r = sub.add_parser("revoke", help="Revoke an API key")
    r.add_argument("key_id")

    rot = sub.add_parser("rotate", help="Rotate an API key")
    rot.add_argument("key_id")

    args = parser.parse_args(argv)
    store = ApiKeyStore(args.db or _default_db_path())

    if args.command == "create":
        key_id, raw_key = store.create_key(
            tenant_id=args.tenant,
            name=args.name,
            scopes=args.scopes.split(","),
        )
        print(
            json.dumps({"key_id": key_id, "raw_key": raw_key, "tenant_id": args.tenant})
        )
        return 0
    if args.command == "list":
        print(json.dumps(store.list_keys(tenant_id=args.tenant), indent=2))
        return 0
    if args.command == "revoke":
        ok = store.revoke_key(args.key_id)
        print(json.dumps({"revoked": ok, "key_id": args.key_id}))
        return 0 if ok else 1
    if args.command == "rotate":
        key_id, raw_key = store.rotate_key(args.key_id)
        print(json.dumps({"key_id": key_id, "raw_key": raw_key}))
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
