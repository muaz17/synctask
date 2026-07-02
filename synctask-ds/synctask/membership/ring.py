"""Logical ring construction for LCR (adapted from the course's ring.py).

The ring is the sorted list of alive node ids. ``successor`` returns the next
node clockwise; ``next_alive_successor`` skips ids that are no longer in the
alive set, which is the hardening that keeps the election token moving when a
node dies mid-election.
"""
from __future__ import annotations

from typing import List, Optional

from ..common import node_id as nid


def form_ring(member_ids: List[str]) -> List[str]:
    """Deterministic ring: every node computes the identical ordering."""
    return sorted(set(member_ids), key=nid.sort_key)


def successor(ring: List[str], node: str) -> Optional[str]:
    if node not in ring or len(ring) < 2:
        return None
    i = ring.index(node)
    return ring[(i + 1) % len(ring)]


def next_alive_successor(ring: List[str], node: str, alive: set) -> Optional[str]:
    """Next node after ``node`` that is still in ``alive`` (excluding ``node``)."""
    if node not in ring:
        # ``node`` may have been pruned; walk from the nearest position.
        candidates = [n for n in ring if n in alive and n != node]
        return candidates[0] if candidates else None
    n = len(ring)
    i = ring.index(node)
    for step in range(1, n):
        candidate = ring[(i + step) % n]
        if candidate != node and candidate in alive:
            return candidate
    return None


def highest(member_ids: List[str]) -> Optional[str]:
    if not member_ids:
        return None
    return max(member_ids, key=nid.sort_key)
