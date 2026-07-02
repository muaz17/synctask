"""The replicated state machine: a shared to-do list.

``apply`` is deterministic and idempotent-friendly: applying the same committed
operation twice leaves the state unchanged. Determinism is what lets every
replica reach the same state from the same ordered operation log.

Operation shape (a plain JSON dict)::

    {"op_uuid": str, "type": "ADD|EDIT|PRIORITY|COMPLETE|DELETE",
     "task_id": str, "text": str?, "priority": int?, "done": bool?,
     "actor": str?, "lamport": int?}
"""
from __future__ import annotations

import threading
from typing import Any, Dict, List

OP_TYPES = {"ADD", "EDIT", "PRIORITY", "COMPLETE", "DELETE"}


class TodoStore:
    def __init__(self) -> None:
        # task_id -> {"task_id", "text", "priority", "done"} (insertion ordered)
        self._tasks: Dict[str, Dict[str, Any]] = {}
        self._lock = threading.RLock()

    # -- mutation -----------------------------------------------------------
    def apply(self, op: Dict[str, Any]) -> None:
        """Apply one operation. Unknown/duplicate-effect ops are safe no-ops."""
        op_type = op.get("type")
        task_id = op.get("task_id")
        if op_type not in OP_TYPES or not task_id:
            return
        with self._lock:
            if op_type == "ADD":
                # Idempotent: re-adding an existing id does not duplicate it.
                if task_id not in self._tasks:
                    self._tasks[task_id] = {
                        "task_id": task_id,
                        "text": op.get("text", ""),
                        "priority": int(op.get("priority", 3)),
                        "done": False,
                    }
            elif op_type == "EDIT":
                task = self._tasks.get(task_id)
                if task is not None:
                    task["text"] = op.get("text", task["text"])
            elif op_type == "PRIORITY":
                task = self._tasks.get(task_id)
                if task is not None:
                    task["priority"] = int(op.get("priority", task["priority"]))
            elif op_type == "COMPLETE":
                task = self._tasks.get(task_id)
                if task is not None:
                    task["done"] = bool(op.get("done", True))
            elif op_type == "DELETE":
                self._tasks.pop(task_id, None)

    # -- snapshot / restore -------------------------------------------------
    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            return {"tasks": [dict(t) for t in self._tasks.values()]}

    def load(self, snapshot: Dict[str, Any]) -> None:
        with self._lock:
            self._tasks = {}
            for task in snapshot.get("tasks", []):
                self._tasks[task["task_id"]] = dict(task)

    # -- reads --------------------------------------------------------------
    def listing(self) -> List[Dict[str, Any]]:
        """Tasks ordered by priority (1 = highest), then insertion order."""
        with self._lock:
            items = list(self._tasks.values())
        return sorted(
            (dict(t) for t in items),
            key=lambda t: (t["priority"], t["done"]),
        )

    def __len__(self) -> int:
        with self._lock:
            return len(self._tasks)
