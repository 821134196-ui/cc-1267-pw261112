"""Server-side **persistent** acknowledgment stores.

Two implementations share one interface so the gateway can run either and the
benchmark can compare their space / resend cost on identical ack histories:

* :class:`BitmapAckStore` - exact per-sequence confirmation state.  A packed
  bitset per client plus an append-only, fsynced JSON journal.  Pointwise acks
  set individual bits; cumulative range acks set a whole prefix (range acks
  are just a compact encoding of ``1..upto``).  Reconnect replay is the exact
  set of unacked sequences: gaps are never skipped and confirmed commands are
  never resent.

* :class:`ContiguousAckStore` - the old-protocol retention shape: a single
  ``upto`` integer per client persisted atomically.  It can only represent a
  contiguous confirmed prefix; anything confirmed out of order (pointwise
  islands beyond the prefix) is not retained.  This is the baseline used in
  the cost comparison, not the production gateway backend.

Durability boundary: :meth:`AckStore.commit` returns only after the journal
write is flushed and fsynced (bitmap) or the cursor file is atomically
replaced and the directory fsynced (contiguous).  The gateway sends
``ack_flushed`` only after that point.  Memory-only :class:`~gateway.stage.AckStage`
entries never reach this layer until a flush.
"""

from __future__ import annotations

import json
import os
import threading
import time
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Set

from .planner import contiguous_frontier, exact_pending


def safe_client_name(client_id: str) -> str:
    """Map an arbitrary client id to a filesystem-safe stem (no collisions)."""
    import hashlib

    digest = hashlib.sha1(client_id.encode("utf-8")).hexdigest()[:16]
    return f"c-{digest}"


def _fsync_dir(path: Path) -> None:
    try:
        fd = os.open(str(path), os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _popcount(data: "bytearray | bytes") -> int:
    """Number of set bits in a packed bitmap (bytearray has no bit_count)."""
    return int.from_bytes(bytes(data), "little").bit_count()


class AckStore(ABC):
    backend_name = "abstract"

    @abstractmethod
    def commit(self, client_id: str, ops: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Durably apply one flushed stage batch (list of ack ops).

        Returns one result dict per op: ``{"kind", "newly": [...], "overlap": [...]}``.
        """

    @abstractmethod
    def pending(self, client_id: str, high_water: int) -> List[int]:
        """Sequences in ``1..high_water`` that still need delivery."""

    @abstractmethod
    def frontier(self, client_id: str) -> int:
        """Longest contiguous confirmed prefix (largest C with 1..C confirmed)."""

    @abstractmethod
    def confirmed(self, client_id: str) -> Set[int]:
        """Exact set of confirmed sequences (best-effort for scalar backends)."""

    @abstractmethod
    def stats(self) -> Dict[str, Dict[str, Any]]:
        """Per-client diagnostics."""

    def snapshot_all(self) -> None:
        """Write compact on-disk snapshots (optional for journal-backed stores)."""

    def close(self) -> None:  # pragma: no cover - default no-op
        pass


class BitmapAckStore(AckStore):
    """Exact bitmap acknowledgment store with an append-only redo journal."""

    backend_name = "bitmap"

    def __init__(self, directory: str | Path):
        self.dir = Path(directory)
        self.bitmap_dir = self.dir / "bitmaps"
        self.bitmap_dir.mkdir(parents=True, exist_ok=True)
        self.journal_path = self.dir / "ack.journal"
        self._lock = threading.RLock()
        # client_id -> packed bytearray (bit seq-1)
        self._bits: Dict[str, bytearray] = {}
        self._jf = open(self.journal_path, "a", encoding="utf-8", buffering=1)
        self._replay_journal()

    # ------------------------------------------------------------------ replay
    def _replay_journal(self) -> None:
        if not self.journal_path.exists() or self.journal_path.stat().st_size == 0:
            return
        with open(self.journal_path, "r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                record = json.loads(line)
                cid = record["client"]
                for op in record.get("ops", []):
                    self._apply_op_memory(cid, op)

    # ------------------------------------------------------------- bitmap ops
    @staticmethod
    def _ensure(bits: bytearray, seq: int) -> bytearray:
        needed = (seq + 7) // 8
        if len(bits) < needed:
            bits.extend(b"\x00" * (needed - len(bits)))
        return bits

    def _get_bits(self, client_id: str) -> bytearray:
        bits = self._bits.get(client_id)
        if bits is None:
            bits = bytearray()
            self._bits[client_id] = bits
        return bits

    @staticmethod
    def _set_bit(bits: bytearray, seq: int) -> None:
        byte_idx = (seq - 1) // 8
        if len(bits) <= byte_idx:
            bits.extend(b"\x00" * (byte_idx + 1 - len(bits)))
        bits[byte_idx] |= 1 << ((seq - 1) % 8)

    @staticmethod
    def _get_bit(bits: bytearray, seq: int) -> bool:
        byte_idx = (seq - 1) // 8
        if byte_idx >= len(bits):
            return False
        return bool(bits[byte_idx] & (1 << ((seq - 1) % 8)))

    def _apply_op_memory(self, client_id: str, op: Dict[str, Any]) -> Dict[str, Any]:
        kind = op.get("kind")
        bits = self._get_bits(client_id)
        newly: List[int] = []
        overlap: List[int] = []
        if kind == "point":
            for raw in op.get("seqs", []):
                seq = int(raw)
                if seq < 1:
                    continue
                if self._get_bit(bits, seq):
                    overlap.append(seq)
                else:
                    self._set_bit(bits, seq)
                    newly.append(seq)
        elif kind == "range":
            upto = int(op["upto"])
            if upto < 1:
                return {"kind": "range", "upto": upto, "newly": [], "overlap": []}
            self._ensure(bits, upto)
            for seq in range(1, upto + 1):
                if self._get_bit(bits, seq):
                    overlap.append(seq)
                else:
                    self._set_bit(bits, seq)
                    newly.append(seq)
        else:
            raise ValueError(f"unknown ack op kind: {kind!r}")
        return {"kind": kind, "newly": sorted(newly), "overlap": sorted(overlap)}

    # ------------------------------------------------------------ persistence
    def commit(self, client_id: str, ops: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        with self._lock:
            results = [self._apply_op_memory(client_id, op) for op in ops]
            record = {"ts": time.time(), "client": client_id, "ops": ops}
            self._jf.write(json.dumps(record, separators=(",", ":"), ensure_ascii=False) + "\n")
            self._jf.flush()
            os.fsync(self._jf.fileno())
            return results

    def snapshot_all(self) -> None:
        """Atomically write packed bitmap files (compact retention representation)."""
        with self._lock:
            for cid, bits in self._bits.items():
                stem = safe_client_name(cid)
                bin_path = self.bitmap_dir / f"{stem}.bin"
                meta_path = self.bitmap_dir / f"{stem}.meta.json"
                tmp_bin = bin_path.with_suffix(".bin.tmp")
                tmp_meta = meta_path.with_suffix(".json.tmp")
                tmp_bin.write_bytes(bytes(bits))
                os.replace(tmp_bin, bin_path)
                meta = {
                    "client_id": cid,
                    "encoding": "packed-bitmap",
                    "bit_for_seq": "seq-1",
                    "bytes": len(bits),
                    "max_seq_covered": len(bits) * 8,
                    "confirmed_count": _popcount(bits),
                }
                tmp_meta.write_text(json.dumps(meta, indent=2, sort_keys=True))
                os.replace(tmp_meta, meta_path)
            _fsync_dir(self.bitmap_dir)
            _fsync_dir(self.dir)

    def load_snapshot_into(self, client_id: str) -> Optional[bytearray]:
        """Load a compact snapshot if present (used by tooling/benchmarks)."""
        stem = safe_client_name(client_id)
        bin_path = self.bitmap_dir / f"{stem}.bin"
        if not bin_path.exists():
            return None
        return bytearray(bin_path.read_bytes())

    # ---------------------------------------------------------------- queries
    def confirmed(self, client_id: str) -> Set[int]:
        with self._lock:
            bits = self._bits.get(client_id)
            if bits is None:
                return set()
            out: Set[int] = set()
            for byte_idx, value in enumerate(bits):
                base = byte_idx * 8 + 1
                for bit in range(8):
                    if value & (1 << bit):
                        out.add(base + bit)
            return out

    def pending(self, client_id: str, high_water: int) -> List[int]:
        return exact_pending(self.confirmed(client_id), high_water)

    def frontier(self, client_id: str) -> int:
        return contiguous_frontier(self.confirmed(client_id))

    def stats(self) -> Dict[str, Dict[str, Any]]:
        with self._lock:
            out: Dict[str, Dict[str, Any]] = {}
            for cid, bits in self._bits.items():
                confirmed_count = _popcount(bits)
                out[cid] = {
                    "backend": self.backend_name,
                    "confirmed_count": confirmed_count,
                    "contiguous_frontier": contiguous_frontier(
                        {i for i in range(1, len(bits) * 8 + 1) if self._get_bit(bits, i)}
                    ),
                    "bitmap_bytes": len(bits),
                    "bitmap_bits_per_command": 1.0,
                }
            journal_bytes = self.journal_path.stat().st_size if self.journal_path.exists() else 0
            if out:
                out["__journal__"] = {"journal_bytes": journal_bytes}
            return out

    def close(self) -> None:
        with self._lock:
            try:
                self._jf.flush()
                os.fsync(self._jf.fileno())
            finally:
                self._jf.close()


class ContiguousAckStore(AckStore):
    """Baseline store: one durable contiguous position per client.

    Only ``range`` ops (cumulative prefix acks) advance the cursor.  Pointwise
    ops cannot be represented by a scalar and are reported as ignored; the
    benchmark models the best-case scalar frontier separately in
    :mod:`gateway.cost`.
    """

    backend_name = "contiguous"

    def __init__(self, directory: str | Path):
        self.dir = Path(directory)
        self.cursor_dir = self.dir / "cursors"
        self.cursor_dir.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._cursors: Dict[str, int] = {}
        for path in self.cursor_dir.glob("*.json"):
            data = json.loads(path.read_text(encoding="utf-8"))
            self._cursors[data["client_id"]] = int(data.get("upto", 0))

    def _cursor_path(self, client_id: str) -> Path:
        return self.cursor_dir / f"{safe_client_name(client_id)}.json"

    def _write_cursor(self, client_id: str, upto: int) -> None:
        path = self._cursor_path(client_id)
        tmp = path.with_suffix(".json.tmp")
        payload = {"client_id": client_id, "upto": upto, "updated_at": time.time()}
        tmp.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
        os.replace(tmp, path)
        _fsync_dir(self.cursor_dir)

    def commit(self, client_id: str, ops: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        with self._lock:
            current = self._cursors.get(client_id, 0)
            results: List[Dict[str, Any]] = []
            for op in ops:
                kind = op.get("kind")
                if kind == "range":
                    upto = max(current, int(op["upto"]))
                    newly = list(range(current + 1, upto + 1)) if upto > current else []
                    overlap = list(range(1, min(current, upto) + 1)) if upto > 0 else []
                    current = upto
                    self._cursors[client_id] = current
                    self._write_cursor(client_id, current)
                    results.append(
                        {"kind": "range", "upto": upto, "newly": newly, "overlap": overlap}
                    )
                else:
                    # A scalar contiguous position has no way to retain isolated
                    # pointwise confirmations.
                    results.append(
                        {
                            "kind": "point",
                            "seqs": list(op.get("seqs", [])),
                            "newly": [],
                            "overlap": [],
                            "ignored": True,
                            "reason": "contiguous-only store cannot retain pointwise acks",
                        }
                    )
            return results

    def confirmed(self, client_id: str) -> Set[int]:
        return set(range(1, self._cursors.get(client_id, 0) + 1))

    def pending(self, client_id: str, high_water: int) -> List[int]:
        c = self._cursors.get(client_id, 0)
        return list(range(c + 1, high_water + 1))

    def frontier(self, client_id: str) -> int:
        return self._cursors.get(client_id, 0)

    def stats(self) -> Dict[str, Dict[str, Any]]:
        with self._lock:
            out: Dict[str, Dict[str, Any]] = {}
            for cid, upto in self._cursors.items():
                path = self._cursor_path(cid)
                out[cid] = {
                    "backend": self.backend_name,
                    "contiguous_frontier": upto,
                    "cursor_file_bytes": path.stat().st_size if path.exists() else 0,
                }
            return out
