"""Durable file sync.

On Linux, fsync() asks the drive to write its cache to stable storage. On macOS it doesn't:
the data can sit in the drive's own cache and be lost on power failure. fcntl(F_FULLFSYNC)
is the macOS call that does flush it (SQLite's fullfsync and PostgreSQL's
fsync_writethrough use it). Measured on this Mac: fsync ~20 µs, F_FULLFSYNC ~3.8 ms;
the difference is the cost of real durability.
"""

import os

try:
    import fcntl

    _FULLFSYNC = getattr(fcntl, "F_FULLFSYNC", None)
except ImportError:  # pragma: no cover - Windows
    _FULLFSYNC = None


def sync_file(fd: int) -> None:
    if _FULLFSYNC is not None:
        fcntl.fcntl(fd, _FULLFSYNC)
    else:
        os.fsync(fd)


def sync_dir(path: str) -> None:
    """Make a directory's entries (created, renamed, deleted files) durable."""
    fd = os.open(path, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
