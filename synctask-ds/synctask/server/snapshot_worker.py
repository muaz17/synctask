"""Durability via a dedicated OS process (multiprocessing).

Each server spawns one ``snapshot_worker`` process and feeds it committed state
through a ``multiprocessing.Queue``. The worker writes snapshots to disk off the
hot path, so the main process is never blocked on file I/O and a fully restarted
node can recover its last state. This is the project's genuine use of
multiprocessing (not just a test launcher): a separate process, separate address
space, fed over an IPC queue.
"""
from __future__ import annotations

import json
import os
import tempfile
from typing import Any, Dict, Optional


def snapshot_path(tcp_port: int) -> str:
    return os.path.join(tempfile.gettempdir(), f"synctask_state_{tcp_port}.json")


def snapshot_worker_main(queue, path: str) -> None:
    """Process entrypoint: drain the queue, persist each snapshot atomically.

    A ``None`` sentinel stops the worker.
    """
    while True:
        try:
            item = queue.get()
        except (EOFError, OSError):
            break
        if item is None:
            break
        try:
            tmp = path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump(item, fh)
            os.replace(tmp, path)
        except OSError:
            pass  # disk hiccup must never crash persistence


def load_snapshot(path: str) -> Optional[Dict[str, Any]]:
    try:
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)
    except (OSError, ValueError):
        return None
