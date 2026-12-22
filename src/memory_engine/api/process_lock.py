"""Non-blocking exclusive process lock guarding single-API-process state."""

from __future__ import annotations

import fcntl
import os
from pathlib import Path


class SingleProcessLock:
    """Acquire an exclusive non-blocking flock on `<data_dir>/.api.lock`.

    Prevents multiple API processes from sharing in-process MetricsRegistry,
    RateLimiter, and background workers against the same data directory.
    NOTE: flock is not reliable on network filesystems (NFS/SMB/EFS); rolling
    deploys must stop the old instance before starting the new one.
    """

    def __init__(self, data_dir: str | Path) -> None:
        self.lock_path = Path(data_dir) / ".api.lock"
        self._fd: int | None = None

    def acquire(self) -> None:
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(str(self.lock_path), os.O_CREAT | os.O_RDWR, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            os.close(fd)
            raise RuntimeError(
                f"Another API process already holds the single-process lock at {self.lock_path}. "
                "Only one API process may run per data directory; stop the existing instance first."
            ) from exc
        os.ftruncate(fd, 0)
        os.write(fd, f"{os.getpid()}\n".encode("ascii"))
        self._fd = fd

    def release(self) -> None:
        if self._fd is None:
            return
        try:
            fcntl.flock(self._fd, fcntl.LOCK_UN)
        finally:
            os.close(self._fd)
            self._fd = None
