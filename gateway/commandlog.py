"""Durable append-only command log.

The gateway persists every command it forwards *before* fanning it out, so a
process restart can reconstruct the stream and replay it to reconnecting
clients.  Records are JSON lines with one ``fsync`` per appended record.
"""

from __future__ import annotations

import json
import os
import threading
import time
from pathlib import Path
from typing import Any, Callable, Dict, Optional


class CommandLog:
    """Monotonic sequence log backed by ``commands.log`` (JSONL)."""

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._records: Dict[int, Dict[str, Any]] = {}
        self._high_water = 0
        self._fh = open(self.path, "a", encoding="utf-8", buffering=1)
        self._replay()

    def _replay(self) -> None:
        if not self.path.exists() or self.path.stat().st_size == 0:
            return
        with open(self.path, "r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                rec = json.loads(line)
                seq = int(rec["seq"])
                self._records[seq] = rec
                if seq > self._high_water:
                    self._high_water = seq
        # Defensive: sequence numbers must be contiguous from 1.
        expected = 1
        for seq in sorted(self._records):
            if seq != expected:
                raise RuntimeError(f"command log gap: expected seq {expected}, found {seq}")
            expected += 1

    @property
    def high_water(self) -> int:
        with self._lock:
            return self._high_water

    def get(self, seq: int) -> Optional[Dict[str, Any]]:
        with self._lock:
            return self._records.get(seq)

    def add(self, payload_factory: Callable[[int], Dict[str, Any]]) -> int:
        """Append a command. ``payload_factory(seq)`` builds the payload.

        Returns the assigned sequence number.  The record is fsynced before
        this method returns, so the command survives a gateway crash.
        """
        with self._lock:
            seq = self._high_water + 1
            payload = payload_factory(seq)
            rec = {"seq": seq, "ts": time.time(), "payload": payload}
            self._fh.write(json.dumps(rec, separators=(",", ":"), ensure_ascii=False) + "\n")
            self._fh.flush()
            os.fsync(self._fh.fileno())
            self._records[seq] = rec
            self._high_water = seq
            return seq

    def all_records(self):
        with self._lock:
            return [self._records[s] for s in sorted(self._records)]

    def close(self) -> None:
        with self._lock:
            try:
                self._fh.flush()
                os.fsync(self._fh.fileno())
            finally:
                self._fh.close()
