"""Production-safe entrypoint that validates config BEFORE spawning uvicorn.

Uvicorn's multiprocessing supervisor exits 0 even when child workers fail
startup. Validating single-worker env vars and production secrets here ensures
the container parent process exits non-zero with a clear message on stderr.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

from memory_engine.api.middleware import validate_production_secrets


def main(argv: list[str] | None = None) -> int:
    args = list(sys.argv[1:] if argv is None else argv)
    data_dir = Path(os.environ.get("MEMORY_DATA_DIR", ".memory_data")).resolve()
    try:
        validate_production_secrets(str(data_dir / "memories.sqlite3"))
    except RuntimeError as exc:
        print(f"ERROR: Startup validation failed: {exc}", file=sys.stderr, flush=True)
        return 1

    import uvicorn

    host = "0.0.0.0"
    port = 8000
    timeout_graceful_shutdown = 15
    i = 0
    while i < len(args):
        if args[i] == "--host" and i + 1 < len(args):
            host = args[i + 1]
            i += 2
        elif args[i] == "--port" and i + 1 < len(args):
            port = int(args[i + 1])
            i += 2
        elif args[i] == "--timeout-graceful-shutdown" and i + 1 < len(args):
            timeout_graceful_shutdown = int(args[i + 1])
            i += 2
        else:
            i += 1

    uvicorn.run(
        "memory_engine.api.app:app",
        host=host,
        port=port,
        timeout_graceful_shutdown=timeout_graceful_shutdown,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
