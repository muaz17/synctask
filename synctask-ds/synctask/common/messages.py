"""The wire protocol: message type constants and small constructor helpers.

Every datagram/frame is a JSON object with a ``"t"`` (type) field and a
``"magic"`` field. UDP messages also carry the sender's advertised identity so
replies can be unicast back to the right control port.

Transport split:
  * UDP  -> discovery, heartbeats, election (control plane)
  * TCP  -> client ops, ordered COMMIT delivery, server-to-server replication
"""
from __future__ import annotations

from typing import Any, Dict

from .. import config

# --- UDP: discovery ---------------------------------------------------------
SERVER_HELLO = "SERVER_HELLO"      # new server announces itself
SERVER_WELCOME = "SERVER_WELCOME"  # existing server replies with group view
CLIENT_DISCOVER = "CLIENT_DISCOVER"  # client looks for the master
SERVER_OFFER = "SERVER_OFFER"      # server tells client who the master is

# --- UDP: heartbeats --------------------------------------------------------
HEARTBEAT = "HEARTBEAT"

# --- UDP: election (LCR) ----------------------------------------------------
ELECTION = "ELECTION"          # {"mid": node_id} circulating the ring
ELECTION_ACK = "ELECTION_ACK"  # hop acknowledgement (hardening)
COORDINATOR = "COORDINATOR"    # {"leader": node_id} announces the winner

# --- TCP: client <-> server -------------------------------------------------
CLIENT_HELLO = "CLIENT_HELLO"      # {"client_id"}
OP = "OP"                          # {"op": <operation>} mutation request
OP_ACK = "OP_ACK"                  # {"op_uuid", "seq"} master accepted+ordered
COMMIT = "COMMIT"                  # {"seq", "op"} ordered delivery to clients
STATE_SNAPSHOT = "STATE_SNAPSHOT"  # {"seq", "snapshot"} full state transfer
REDIRECT = "REDIRECT"              # {"master"} you reached a backup, go here
NACK = "NACK"                      # {"from_seq", "to_seq"} request retransmit
KEEPALIVE = "KEEPALIVE"            # client liveness ping over UDP control

# --- TCP: server <-> server (replication) -----------------------------------
BACKUP_HELLO = "BACKUP_HELLO"      # {"node_id", "have_seq"} backup attaches
REPLICATE = "REPLICATE"            # {"seq", "op"} master -> backup
REPLICATE_ACK = "REPLICATE_ACK"    # {"seq"} backup -> master (quorum vote)


def _base(msg_type: str) -> Dict[str, Any]:
    return {"t": msg_type, "magic": config.MAGIC}


def udp(msg_type: str, sender_id: str, udp_port: int, **fields) -> Dict[str, Any]:
    """Build a UDP control message tagged with the sender's reply address."""
    msg = _base(msg_type)
    msg["sender"] = sender_id
    msg["reply_port"] = udp_port
    msg.update(fields)
    return msg


def tcp(msg_type: str, **fields) -> Dict[str, Any]:
    msg = _base(msg_type)
    msg.update(fields)
    return msg


def is_valid(msg: Any) -> bool:
    return isinstance(msg, dict) and msg.get("magic") == config.MAGIC and "t" in msg
