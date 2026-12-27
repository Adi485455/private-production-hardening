"""CLI utility to replay erasure tombstones onto a restored SQLite database."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from memory_engine.storage.object_store import ObjectStore
from memory_engine.storage.persistent_memory_service import PersistentMemoryService
from memory_engine.storage.sqlite_memory_repository import SQLiteMemoryRepository


def replay_erasures_from_file(
    *,
    db_path: Path,
    tombstones_file: Path,
    objects_dir: Path | None = None,
) -> int:
    """Re-apply exported tombstone records to a restored database."""
    repo = SQLiteMemoryRepository(db_path)
    svc = PersistentMemoryService(repo)
    obj_store = (
        ObjectStore(objects_dir) if objects_dir and objects_dir.exists() else None
    )
    raw_text = tombstones_file.read_text(encoding="utf-8").strip()
    if not raw_text:
        return 0
    if tombstones_file.suffix == ".jsonl" or not raw_text.startswith("["):
        from memory_engine.storage.tombstone_log import TombstoneLog

        tl = TombstoneLog(tombstones_file)
        if not tl.verify_chain():
            raise RuntimeError(
                f"Tombstone log hash chain verification failed: {tombstones_file}"
            )
        tombstones = tl.read_all()
    else:
        tombstones = json.loads(raw_text)
    applied = 0
    for ts in tombstones:
        scope_type = ts.get("scope_type")
        target_id = ts.get("target_id")
        target_tenant = ts.get("target_tenant_id")
        if not target_tenant:
            continue
        if scope_type == "tenant":
            svc.erase_tenant(
                target_tenant,
                actor_key_id="replay-erasures",
                actor_tenant_id="system",
                object_store=obj_store,
            )
            applied += 1
        elif scope_type == "memory" and target_id:
            from memory_engine.kernel.ids import MemoryId

            try:
                svc.erase_memory(
                    MemoryId(value=target_id),
                    tenant_id=target_tenant,
                    actor_key_id="replay-erasures",
                    actor_tenant_id="system",
                    object_store=obj_store,
                    reason="replay_erasure",
                )
                applied += 1
            except KeyError:
                continue
    return applied


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Replay erasure tombstones onto a restored DB"
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_replay = sub.add_parser(
        "replay-erasures", help="Re-apply tombstones JSON to a restored DB"
    )
    p_replay.add_argument(
        "--db", required=True, type=Path, help="Path to restored memories.sqlite3"
    )
    p_replay.add_argument(
        "--tombstones", required=True, type=Path, help="Path to tombstones JSON file"
    )
    p_replay.add_argument(
        "--objects-dir", type=Path, default=None, help="Optional ObjectStore root"
    )

    p_sync = sub.add_parser(
        "sync-tombstones",
        help="Copy verified tombstone JSONL log to backup destination",
    )
    p_sync.add_argument(
        "--src", required=True, type=Path, help="Source tombstones.jsonl"
    )
    p_sync.add_argument(
        "--dst", required=True, type=Path, help="Destination tombstones.jsonl"
    )

    args = parser.parse_args()
    if args.command == "replay-erasures":
        count = replay_erasures_from_file(
            db_path=args.db,
            tombstones_file=args.tombstones,
            objects_dir=args.objects_dir,
        )
        print(f"Replayed {count} erasure tombstone(s).")
    elif args.command == "sync-tombstones":
        from memory_engine.storage.tombstone_log import TombstoneLog

        res = TombstoneLog(args.src).sync_to(args.dst)
        print(json.dumps(res))


if __name__ == "__main__":
    main()
