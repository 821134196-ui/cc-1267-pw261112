"""Newline-delimited JSON wire protocol shared by gateway, clients and control plane.

Every wire message is one JSON object followed by ``\\n``.  Sequence numbers are
per client stream and start at 1.

Client -> Gateway
------------------
``{"type":"hello","client_id":"c1","protocol":"v1|v2","mid":...?}``
    Resume/identify.  ``protocol`` selects replay shaping:

    * ``v2`` (new client): pointwise acks, replay the *exact* unacked set.
    * ``v1`` (old client): cumulative range acks, replay a contiguous suffix.

``{"type":"ack","mid":"m1","seqs":[7,9]}`` (v2 pointwise; also accepts ``"seq":7``)
``{"type":"ack_range","mid":"m2","upto":5}`` (v1 contiguous prefix confirmation)
``{"type":"ping"}`` / ``{"type":"bye"}``

Gateway -> Client
----------------
``welcome`` (with ``replay_seqs``), ``command``, ``replay_end``,
``ack_staged`` (accepted into the connection stage),
``ack_flushed`` (durable: journal + fsync done, with newly/overlap detail),
``pong``, ``error``.

Control plane (separate TCP port, same framing):
``emit`` / ``flush_acks`` / ``state`` / ``ping`` / ``shutdown``.
"""

from __future__ import annotations

import json
from typing import Any, Dict

PROTOCOL_V1 = "v1"  # old client: contiguous range acks only
PROTOCOL_V2 = "v2"  # new client: per-sequence pointwise acks
PROTOCOLS = (PROTOCOL_V1, PROTOCOL_V2)


def encode(message: Dict[str, Any]) -> bytes:
    """Encode one message as a single JSON line (UTF-8, no whitespace)."""
    return (json.dumps(message, separators=(",", ":"), ensure_ascii=False) + "\n").encode(
        "utf-8"
    )


def decode(line: str | bytes) -> Dict[str, Any]:
    """Decode one JSON line."""
    if isinstance(line, bytes):
        line = line.decode("utf-8")
    line = line.strip()
    if not line:
        raise ValueError("empty protocol line")
    msg = json.loads(line)
    if not isinstance(msg, dict):
        raise ValueError("protocol message must be a JSON object")
    return msg
