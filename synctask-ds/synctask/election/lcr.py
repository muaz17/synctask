"""LeLann-Chang-Roberts (LCR) election decision logic (pure, testable).

This module contains only the per-message decision of the LCR algorithm,
isolated so it can be unit-tested without sockets. Orchestration (sending to the
ring successor, hop acknowledgements, timeouts, announcing the coordinator)
lives in the server node.

Classic non-uniform LCR over a unidirectional ring of unique ids:
  * a node forwards an election id strictly greater than its own,
  * if it sees an id smaller than its own and is not yet a participant, it
    forwards its own id instead (becoming a participant),
  * a smaller id while already a participant is swallowed,
  * receiving its own id back means it has the highest id on the ring -> leader.
"""
from __future__ import annotations

from typing import Optional, Tuple

from ..common import node_id as nid

FORWARD = "FORWARD"   # send ``mid`` to the ring successor
SWALLOW = "SWALLOW"   # drop the message, do nothing
LEADER = "LEADER"     # this node is the elected coordinator


def decide(self_id: str, incoming_mid: str, participant: bool) -> Tuple[str, Optional[str], bool]:
    """Return ``(action, mid_to_forward, new_participant)`` for one ELECTION msg."""
    if nid.is_greater(incoming_mid, self_id):
        return (FORWARD, incoming_mid, True)
    if nid.is_greater(self_id, incoming_mid):
        if not participant:
            return (FORWARD, self_id, True)
        return (SWALLOW, None, True)
    # incoming_mid == self_id: the token travelled the whole ring back to us.
    return (LEADER, self_id, False)
