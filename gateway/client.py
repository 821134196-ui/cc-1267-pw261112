"""Reconnecting client capability (client side of the gateway protocol).

This module is the third separated concern of the design:

* it owns the client identity and the client-side durable state
  (:class:`ClientLocalState`, a JSON file with the processed sequence set),
* it maintains a persistent connection with an automatic reconnect loop and
  resume ``hello`` (same ``client_id`` so the gateway's persistent ack state
  is reused),
* it understands both wire dialects (pointwise ``ack`` for v2 and cumulative
  ``ack_range`` for v1) and records every delivery with a connection epoch so
  the demo can prove idempotent deduplication of at-least-once redelivery.

The demo driver drives scripted ack decisions through the public methods; the
library itself never auto-acks (the application decides when a command is
processed).
"""

from __future__ import annotations

import json
import os
import socket
import threading
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple, Union

from .protocol import encode

Endpoint = Union[Tuple[str, int], Callable[[], Tuple[str, int]]]


class ClientLocalState:
    """Durable client-side resume state (survives a client process restart)."""

    def __init__(self, path: str | Path, client_id: str):
        self.path = Path(path)
        self.client_id = client_id
        self.processed: set[int] = set()
        self.connects = 0
        self._lock = threading.Lock()
        self._load()

    def _load(self) -> None:
        if self.path.exists():
            try:
                data = json.loads(self.path.read_text(encoding="utf-8"))
                self.processed = {int(s) for s in data.get("processed", [])}
                self.connects = int(data.get("connects", 0))
            except (json.JSONDecodeError, OSError, ValueError):
                # Corrupt local state must not block the client; gateway state
                # remains the authoritative ack record.
                self.processed = set()

    def mark_processed(self, seq: int) -> bool:
        """Record a processed seq; return True if it was already known (dup)."""
        with self._lock:
            duplicate = seq in self.processed
            self.processed.add(seq)
            self._save_locked()
            return duplicate

    def bump_connects(self) -> None:
        with self._lock:
            self.connects += 1
            self._save_locked()

    def _save_locked(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_name(self.path.name + ".tmp")
        tmp.write_text(
            json.dumps(
                {
                    "client_id": self.client_id,
                    "processed": sorted(self.processed),
                    "connects": self.connects,
                    "updated_at": time.time(),
                },
                separators=(",", ":"),
            ),
            encoding="utf-8",
        )
        os.replace(tmp, self.path)


class ReconnectingClient:
    """A threading client that reconnects automatically and resumes by id."""

    def __init__(
        self,
        client_id: str,
        protocol: str = "v2",
        endpoint: Optional[Endpoint] = None,
        state_path: Optional[str | Path] = None,
        on_command: Optional[Callable[[Dict[str, Any], "ReconnectingClient"], None]] = None,
        name: Optional[str] = None,
        backoff: float = 0.25,
    ):
        self.client_id = client_id
        self.protocol = protocol
        self._endpoint = endpoint if endpoint is not None else ("127.0.0.1", 0)
        self.state = ClientLocalState(state_path, client_id) if state_path else None
        self.on_command = on_command
        self.name = name or f"client-{client_id}"
        self.backoff = backoff

        self._cond = threading.Condition()
        self._closing = threading.Event()
        self._backoff_wake = threading.Event()
        self._send_lock = threading.Lock()
        self._sock: Optional[socket.socket] = None
        self._run_thread: Optional[threading.Thread] = None

        # Observability (all guarded by self._cond).
        self.welcomes: List[Dict[str, Any]] = []
        self.received: List[Dict[str, Any]] = []
        self.staged: Dict[str, Dict[str, Any]] = {}
        self.flushed: Dict[str, Dict[str, Any]] = {}
        self.errors: List[Dict[str, Any]] = []
        self.connection_no = 0
        self.disconnects = 0
        self._mid = 0

    # ------------------------------------------------------------- lifecycle
    def start(self) -> "ReconnectingClient":
        self._run_thread = threading.Thread(target=self._run_loop, name=self.name, daemon=True)
        self._run_thread.start()
        return self

    def close(self, timeout: float = 5.0) -> None:
        self._closing.set()
        self._backoff_wake.set()
        self._close_sock()
        if self._run_thread is not None:
            self._run_thread.join(timeout=timeout)

    def _resolve_endpoint(self) -> Tuple[str, int]:
        ep = self._endpoint
        if callable(ep):
            return ep()
        return ep

    def _run_loop(self) -> None:
        while not self._closing.is_set():
            self.connection_no += 1
            try:
                host, port = self._resolve_endpoint()
                sock = socket.create_connection((host, port), timeout=5)
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                with self._send_lock:
                    self._sock = sock
                if self.state is not None:
                    self.state.bump_connects()
                self._send_raw(
                    {
                        "type": "hello",
                        "client_id": self.client_id,
                        "protocol": self.protocol,
                        "client": f"{self.name}/1.0",
                        "connects": self.state.connects if self.state else self.connection_no,
                    }
                )
                reader = sock.makefile("r", encoding="utf-8")
                while not self._closing.is_set():
                    line = reader.readline()
                    if line == "":
                        break
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        msg = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    self._handle_message(msg)
            except (OSError, socket.error) as exc:
                with self._cond:
                    self.errors.append(
                        {"kind": "transport", "error": repr(exc), "connection_no": self.connection_no}
                    )
                    self._cond.notify_all()
            except Exception as exc:  # noqa: BLE001 - keep reconnecting
                with self._cond:
                    self.errors.append({"kind": "loop", "error": repr(exc)})
                    self._cond.notify_all()
            finally:
                self._close_sock()
                with self._cond:
                    self.disconnects += 1
                    self._cond.notify_all()
            if self._closing.is_set():
                break
            self._backoff_wake.wait(self.backoff)
            self._backoff_wake.clear()

    # ----------------------------------------------------------------- send
    def _send_raw(self, message: Dict[str, Any]) -> None:
        data = encode(message)
        with self._send_lock:
            sock = self._sock
            if sock is None:
                raise OSError("client is not connected")
            sock.sendall(data)

    def _close_sock(self) -> None:
        with self._send_lock:
            sock = self._sock
            self._sock = None
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass

    def drop(self) -> None:
        """Simulate an abrupt connection loss; the loop reconnects automatically."""
        self._close_sock()

    def switch_protocol(self, protocol: str) -> None:
        """Reconnect using a different protocol dialect (cross-version demo)."""
        self.protocol = protocol
        self.drop()

    def _next_mid(self) -> str:
        self._mid += 1
        return f"{self.client_id}-m{self._mid}"

    def ack_points(self, seqs: Sequence[int]) -> str:
        """Send a v2 pointwise acknowledgment; returns the correlation mid."""
        mid = self._next_mid()
        self._send_raw({"type": "ack", "mid": mid, "seqs": [int(s) for s in seqs]})
        return mid

    def ack_range(self, upto: int) -> str:
        """Send a v1 cumulative contiguous-range acknowledgment."""
        mid = self._next_mid()
        self._send_raw({"type": "ack_range", "mid": mid, "upto": int(upto)})
        return mid

    def ping(self) -> None:
        self._send_raw({"type": "ping", "ts": time.time()})

    # ------------------------------------------------------------- receive
    def _handle_message(self, msg: Dict[str, Any]) -> None:
        mtype = msg.get("type")
        callback_msg: Optional[Dict[str, Any]] = None
        with self._cond:
            if mtype == "welcome":
                msg["_connection_no"] = self.connection_no
                self.welcomes.append(msg)
            elif mtype == "command":
                seq = int(msg["seq"])
                duplicate = False
                if self.state is not None:
                    duplicate = self.state.mark_processed(seq)
                record = {
                    "seq": seq,
                    "epoch": self.connection_no,
                    "duplicate": duplicate,
                    "ts": time.time(),
                    "payload": msg.get("payload"),
                }
                self.received.append(record)
                callback_msg = msg
            elif mtype == "ack_staged":
                self.staged[str(msg.get("mid"))] = msg
            elif mtype == "ack_flushed":
                self.flushed[str(msg.get("mid"))] = msg
            elif mtype == "error":
                self.errors.append(msg)
            self._cond.notify_all()
        if callback_msg is not None and self.on_command is not None:
            try:
                self.on_command(callback_msg, self)
            except Exception as exc:  # noqa: BLE001 - user callback must not kill reader
                with self._cond:
                    self.errors.append({"kind": "callback", "error": repr(exc)})

    # -------------------------------------------------------------- waits
    def wait_welcomes(self, count: int, timeout: float = 15.0) -> Dict[str, Any]:
        """Wait until at least ``count`` welcomes have been observed; return the nth."""
        deadline = time.time() + timeout
        with self._cond:
            while len(self.welcomes) < count:
                remaining = deadline - time.time()
                if remaining <= 0:
                    raise TimeoutError(
                        f"{self.name}: waited for welcome #{count}, got {len(self.welcomes)}; "
                        f"errors={self.errors[-3:]}"
                    )
                self._cond.wait(remaining)
            return self.welcomes[count - 1]

    def wait_staged(self, mid: str, timeout: float = 5.0) -> Dict[str, Any]:
        deadline = time.time() + timeout
        with self._cond:
            while mid not in self.staged:
                if time.time() >= deadline:
                    raise TimeoutError(f"{self.name}: no ack_staged for mid {mid}")
                self._cond.wait(max(0.01, deadline - time.time()))
            return self.staged[mid]

    def wait_flushed(self, mid: str, timeout: float = 10.0) -> Dict[str, Any]:
        deadline = time.time() + timeout
        with self._cond:
            while mid not in self.flushed:
                if time.time() >= deadline:
                    raise TimeoutError(f"{self.name}: no ack_flushed for mid {mid}")
                self._cond.wait(max(0.01, deadline - time.time()))
            return self.flushed[mid]

    def wait_received(self, seqs: Sequence[int], timeout: float = 10.0, epoch: Optional[int] = None) -> List[Dict[str, Any]]:
        wanted = {int(s) for s in seqs}
        deadline = time.time() + timeout
        with self._cond:
            while True:
                have = {
                    r["seq"]
                    for r in self.received
                    if epoch is None or r["epoch"] == epoch
                }
                if wanted.issubset(have):
                    return [r for r in self.received if r["seq"] in wanted and (epoch is None or r["epoch"] == epoch)]
                if time.time() >= deadline:
                    missing = sorted(wanted - have)
                    raise TimeoutError(
                        f"{self.name}: waiting for seqs {sorted(wanted)} (epoch={epoch}); "
                        f"missing {missing}; received={sorted(r['seq'] for r in self.received)}"
                    )
                self._cond.wait(max(0.01, deadline - time.time()))

    def received_seqs(self, epoch: Optional[int] = None) -> List[int]:
        with self._cond:
            return sorted(
                r["seq"] for r in self.received if epoch is None or r["epoch"] == epoch
            )

    def last_welcome(self) -> Optional[Dict[str, Any]]:
        with self._cond:
            return self.welcomes[-1] if self.welcomes else None
