"""Connection-scoped staging for acknowledgments.

This is the *in-connection staged acknowledgment* layer, deliberately separate
from :mod:`gateway.ackstore` (the server-side persistent store):

* A client ack first lands here (memory only) and the gateway immediately
  replies ``ack_staged``.  A staged ack is **not** durable: a ``SIGKILL`` of
  the gateway (or a host crash) loses it and the gateway will redeliver the
  corresponding commands after restart (at-least-once).
* Flushing drains the stage in one batch and hands it to the persistent store,
  which appends a journal record and fsyncs.  Only after that does the gateway
  send ``ack_flushed``.
* A clean connection EOF and a graceful gateway shutdown both flush the stage,
  so orderly disconnects never lose staged acks.

The stage is per :class:`~gateway.server.Session` and dies with the connection
object; it never outlives the connection it belongs to.
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional


@dataclass
class AckEntry:
    """One inbound ack message held in the stage."""

    entry_id: str
    op: Dict[str, Any]
    mid: Optional[str] = None
    received_at: float = field(default_factory=time.time)

    @property
    def kind(self) -> str:
        return str(self.op.get("kind"))

    def summary(self) -> Dict[str, Any]:
        if self.kind == "point":
            return {"kind": "point", "seqs": list(self.op.get("seqs", []))}
        return {"kind": "range", "upto": int(self.op.get("upto", 0))}


class AckStage:
    """Thread-safe coalescing buffer for one client connection."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._entries: List[AckEntry] = []
        self._counter = 0

    def add(self, op: Dict[str, Any], mid: Optional[str] = None) -> AckEntry:
        with self._lock:
            self._counter += 1
            entry = AckEntry(entry_id=f"e{self._counter}", op=op, mid=mid)
            self._entries.append(entry)
            return entry

    def drain(self) -> List[AckEntry]:
        """Remove and return all buffered entries (in arrival order)."""
        with self._lock:
            entries = self._entries
            self._entries = []
            return entries

    def __len__(self) -> int:
        with self._lock:
            return len(self._entries)

    def pending_summary(self) -> List[Dict[str, Any]]:
        with self._lock:
            return [e.summary() for e in self._entries]
