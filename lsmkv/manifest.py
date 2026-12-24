"""The manifest: which SSTables are live (KNOWLEDGE.md section 8).

Never edited in place: write MANIFEST.tmp, fsync it, rename() it over MANIFEST, fsync the
directory. rename() is atomic, so after a crash the manifest is wholly old or wholly new.
"""

from __future__ import annotations

import json
import os
from dataclasses import asdict

from lsmkv.fs import sync_dir, sync_file
from lsmkv.sstable import TableMeta

NAME = "MANIFEST"


def _meta_to_json(m: TableMeta) -> dict:
    d = asdict(m)
    d["min_key"], d["max_key"] = m.min_key.hex(), m.max_key.hex()
    return d


def _meta_from_json(d: dict) -> TableMeta:
    return TableMeta(**{**d, "min_key": bytes.fromhex(d["min_key"]), "max_key": bytes.fromhex(d["max_key"])})


def load(directory: str) -> tuple[list[TableMeta], int, int]:
    """(tables oldest first, next table id, last WAL id already flushed into tables)."""
    path = os.path.join(directory, NAME)
    if not os.path.exists(path):
        return [], 1, 0
    with open(path) as f:
        d = json.load(f)
    return [_meta_from_json(t) for t in d["tables"]], d["next_table_id"], d["flushed_wal"]


def commit(directory: str, tables: list[TableMeta], next_table_id: int, flushed_wal: int) -> None:
    tmp = os.path.join(directory, NAME + ".tmp")
    body = {"tables": [_meta_to_json(t) for t in tables], "next_table_id": next_table_id, "flushed_wal": flushed_wal}
    with open(tmp, "w") as f:
        json.dump(body, f, indent=1)
        f.flush()
        sync_file(f.fileno())
    os.replace(tmp, os.path.join(directory, NAME))
    sync_dir(directory)
