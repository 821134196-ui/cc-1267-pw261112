"""TCP gateway: wires the durable command log, persistent ack store,
connection-scoped ack stage and the reconnect protocol together.

Topology
--------
``DemoDriver / control plane`` --emit--> CommandLog (durable JSONL)
                                      |
                              GatewayServer fan-out
                                      |
              +-----------------------+------------------------+
        v1 old client (range acks)                     v2 new client (point acks)
        ack_range upto=N --> AckStage --> AckStore.commit (journal+fsync)
        hello protocol=v1 -> replay contiguous suffix after frontier
        hello protocol=v2 -> replay exact unacked bitmap set

A separate control TCP port drives deterministic demos (``emit``,
``flush_acks``, ``state``, ``shutdown``).  The same server class is used
in-process by the unit tests with ephemeral ports.
"""

from __future__ import annotations

import json
import os
import queue
import signal
import socket
import threading
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from .ackstore import BitmapAckStore, ContiguousAckStore, AckStore
from .commandlog import CommandLog
from .protocol import PROTOCOL_V1, PROTOCOL_V2, decode, encode
from .stage import AckStage


def _listen(host: str, port: int) -> Tuple[socket.socket, int]:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind((host, port))
    sock.listen(128)
    return sock, sock.getsockname()[1]


class Session:
    """One client TCP connection: outgoing queue + writer thread + ack stage."""

    def __init__(self, server: "GatewayServer", conn: socket.socket, addr: Tuple[str, int]):
        self.server = server
        self.conn = conn
        self.addr = addr
        self.sid = f"s-{id(self) & 0xffffff:06x}"
        self.stage = AckStage()
        self.client_id: Optional[str] = None
        self.protocol: Optional[str] = None
        self.closed = False
        self._outq: "queue.Queue[Optional[Dict[str, Any]]]" = queue.Queue()
        self._writer = threading.Thread(target=self._write_loop, name=f"writer-{self.sid}", daemon=True)

    def start(self) -> None:
        self._writer.start()

    def send(self, message: Dict[str, Any]) -> None:
        if not self.closed:
            self._outq.put(message)

    def _write_loop(self) -> None:
        while True:
            message = self._outq.get()
            if message is None:
                return
            try:
                self.conn.sendall(encode(message))
            except OSError:
                self.closed = True
                return

    def close(self) -> None:
        self.closed = True
        try:
            self._outq.put_nowait(None)
        except Exception:
            pass
        try:
            self.conn.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            self.conn.close()
        except OSError:
            pass


class GatewayServer:
    def __init__(
        self,
        state_dir: str | Path,
        addr_file: str | Path | None = None,
        host: str = "127.0.0.1",
        port: int = 0,
        control_port: int = 0,
        ack_backend: str = "bitmap",
        flush_interval: float = 2.0,
        flush_threshold: int = 64,
    ):
        self.state_dir = Path(state_dir)
        self.state_dir.mkdir(parents=True, exist_ok=True)
        self.addr_file = Path(addr_file) if addr_file else self.state_dir / "addr.json"
        self.host = host
        self.requested_port = port
        self.requested_control_port = control_port
        self.ack_backend = ack_backend
        self.flush_interval = float(flush_interval)
        self.flush_threshold = int(flush_threshold)

        self.stop_event = threading.Event()
        # Serializes stream mutation vs resume so replay and live fan-out can
        # never interleave out of order for a newly resumed session.
        self.stream_lock = threading.RLock()
        self.registry: set[Session] = set()

        self.commands = CommandLog(self.state_dir / "commands.log")
        if ack_backend == "bitmap":
            self.acks: AckStore = BitmapAckStore(self.state_dir / "ack")
        elif ack_backend == "contiguous":
            self.acks = ContiguousAckStore(self.state_dir / "ack-cursor")
        else:
            raise ValueError(f"unknown ack backend {ack_backend!r}")

        self._client_sock: Optional[socket.socket] = None
        self._ctl_sock: Optional[socket.socket] = None
        self.port: int = 0
        self.control_port: int = 0
        self._flush_thread: Optional[threading.Thread] = None
        self._accept_threads: List[threading.Thread] = []

    # ------------------------------------------------------------- lifecycle
    def start(self) -> Dict[str, Any]:
        self._client_sock, self.port = _listen(self.host, self.requested_port)
        self._ctl_sock, self.control_port = _listen(self.host, self.requested_control_port)

        t1 = threading.Thread(target=self._accept_clients, name="accept-clients", daemon=True)
        t2 = threading.Thread(target=self._accept_control, name="accept-control", daemon=True)
        t1.start()
        t2.start()
        self._accept_threads = [t1, t2]

        self._flush_thread = threading.Thread(target=self._flush_loop, name="ack-flusher", daemon=True)
        self._flush_thread.start()

        addr = {
            "host": self.host,
            "port": self.port,
            "control_port": self.control_port,
            "pid": os.getpid(),
            "ack_backend": self.ack_backend,
        }
        tmp = self.addr_file.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(addr, indent=2, sort_keys=True), encoding="utf-8")
        os.replace(tmp, self.addr_file)
        return addr

    def request_stop(self) -> None:
        self.stop_event.set()

    def wait_stopped(self, timeout: Optional[float] = None) -> bool:
        return self.stop_event.wait(timeout)

    def shutdown(self) -> None:
        self.stop_event.set()
        for sock in (self._client_sock, self._ctl_sock):
            if sock is not None:
                try:
                    sock.close()
                except OSError:
                    pass
        # Graceful shutdown: persist every connection-stage ack first.
        try:
            self.flush_all_stages()
        except Exception as exc:  # noqa: BLE001 - shutdown must continue
            print(f"[gateway] flush-on-shutdown error: {exc!r}", flush=True)
        try:
            self.acks.snapshot_all()
        except Exception as exc:  # noqa: BLE001
            print(f"[gateway] snapshot error: {exc!r}", flush=True)
        try:
            self.acks.close()
        except Exception:  # noqa: BLE001
            pass
        try:
            self.commands.close()
        except Exception:  # noqa: BLE001
            pass
        with self.stream_lock:
            sessions = list(self.registry)
        for session in sessions:
            session.close()

    # ------------------------------------------------------------ accept loops
    def _accept_clients(self) -> None:
        assert self._client_sock is not None
        while not self.stop_event.is_set():
            try:
                conn, addr = self._client_sock.accept()
            except OSError:
                return
            conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            thread = threading.Thread(
                target=self._handle_client, args=(conn, addr), name="client-conn", daemon=True
            )
            thread.start()

    def _accept_control(self) -> None:
        assert self._ctl_sock is not None
        while not self.stop_event.is_set():
            try:
                conn, addr = self._ctl_sock.accept()
            except OSError:
                return
            thread = threading.Thread(
                target=self._handle_control_conn, args=(conn,), name="control-conn", daemon=True
            )
            thread.start()

    # ------------------------------------------------------------- client I/O
    def _handle_client(self, conn: socket.socket, addr: Tuple[str, int]) -> None:
        session = Session(self, conn, addr)
        session.start()
        try:
            reader = conn.makefile("r", encoding="utf-8")
            for raw_line in reader:
                line = raw_line.strip()
                if not line:
                    continue
                try:
                    msg = decode(line)
                except (ValueError, json.JSONDecodeError):
                    session.send({"type": "error", "code": "bad_json", "message": "unparseable frame"})
                    continue
                try:
                    self.dispatch(session, msg)
                except Exception as exc:  # noqa: BLE001 - one bad message must not kill conn
                    session.send({"type": "error", "code": "internal", "message": repr(exc)})
        except (OSError, ConnectionError):
            pass
        finally:
            self._close_session(session)

    def dispatch(self, session: Session, msg: Dict[str, Any]) -> None:
        mtype = msg.get("type")
        if mtype == "hello":
            self._handle_hello(session, msg)
        elif mtype == "ping":
            session.send({"type": "pong", "ts": time.time()})
        elif mtype in ("ack", "ack_range") or ("upto" in msg and mtype == "ack"):
            self._handle_ack(session, msg)
        elif mtype == "bye":
            session.close()
        else:
            session.send({"type": "error", "code": "unknown_type", "message": f"unknown message type {mtype!r}"})

    def _handle_hello(self, session: Session, msg: Dict[str, Any]) -> None:
        client_id = str(msg.get("client_id", "")).strip()
        protocol = str(msg.get("protocol", PROTOCOL_V1)).strip()
        if not client_id:
            session.send({"type": "error", "code": "missing_client_id", "message": "hello requires client_id"})
            return
        if protocol not in (PROTOCOL_V1, PROTOCOL_V2):
            session.send({"type": "error", "code": "bad_protocol", "message": f"protocol must be {PROTOCOL_V1} or {PROTOCOL_V2}"})
            return

        with self.stream_lock:
            high_water = self.commands.high_water
            if protocol == PROTOCOL_V2:
                # New client: exact gap-aware replay from the bitmap.
                replay = self.acks.pending(client_id, high_water)
            else:
                # Old client: contiguous suffix after its durable frontier.
                cursor = self.acks.frontier(client_id)
                replay = list(range(cursor + 1, high_water + 1))

            session.client_id = client_id
            session.protocol = protocol
            self.registry.add(session)

            session.send(
                {
                    "type": "welcome",
                    "client_id": client_id,
                    "protocol": protocol,
                    "high_water": high_water,
                    "replay_count": len(replay),
                    "replay_seqs": replay,
                    "resume": True,
                    "server_ts": time.time(),
                }
            )
            for seq in replay:
                rec = self.commands.get(seq)
                if rec is None:  # pragma: no cover - log is contiguous
                    continue
                session.send({"type": "command", "seq": seq, "payload": rec["payload"]})
            session.send({"type": "replay_end", "high_water": high_water, "count": len(replay)})

    def _handle_ack(self, session: Session, msg: Dict[str, Any]) -> None:
        if session.client_id is None:
            session.send({"type": "error", "code": "hello_first", "message": "send hello before acks"})
            return

        mid = msg.get("mid")
        mtype = msg.get("type")
        if mtype == "ack_range" or (mtype == "ack" and "upto" in msg):
            try:
                upto = int(msg["upto"])
            except (KeyError, TypeError, ValueError):
                session.send({"type": "error", "code": "bad_ack", "message": "ack_range requires integer upto"})
                return
            if upto < 1:
                upto = 0
            op: Dict[str, Any] = {"kind": "range", "upto": upto}
            staging_summary = {"kind": "range", "upto": upto}
        else:
            raw_seqs = msg.get("seqs")
            if raw_seqs is None and "seq" in msg:
                raw_seqs = [msg["seq"]]
            if not raw_seqs:
                session.send({"type": "error", "code": "bad_ack", "message": "ack requires seq or seqs"})
                return
            try:
                seqs = sorted({int(s) for s in raw_seqs if int(s) >= 1})
            except (TypeError, ValueError):
                session.send({"type": "error", "code": "bad_ack", "message": "ack seqs must be integers"})
                return
            if not seqs:
                session.send({"type": "error", "code": "bad_ack", "message": "ack seqs must be positive"})
                return
            op = {"kind": "point", "seqs": seqs}
            staging_summary = {"kind": "point", "seqs": seqs}

        entry = session.stage.add(op, mid=mid)
        session.send(
            {
                "type": "ack_staged",
                "mid": mid,
                "entry_id": entry.entry_id,
                "staged": True,
                "durable": False,
                **staging_summary,
            }
        )
        if len(session.stage) >= self.flush_threshold:
            self.flush_session_stage(session)

    # ------------------------------------------------------------- flushing
    def flush_session_stage(self, session: Session) -> int:
        entries = session.stage.drain()
        if not entries or session.client_id is None:
            return 0
        ops = [e.op for e in entries]
        results = self.acks.commit(session.client_id, ops)
        for entry, result in zip(entries, results):
            session.send(
                {
                    "type": "ack_flushed",
                    "mid": entry.mid,
                    "entry_id": entry.entry_id,
                    "ok": True,
                    "durable": True,
                    "result": result,
                }
            )
        return len(entries)

    def flush_all_stages(self) -> int:
        total = 0
        with self.stream_lock:
            sessions = list(self.registry)
        for session in sessions:
            try:
                total += self.flush_session_stage(session)
            except Exception as exc:  # noqa: BLE001
                print(f"[gateway] flush session {session.sid} failed: {exc!r}", flush=True)
        return total

    def _flush_loop(self) -> None:
        while not self.stop_event.wait(self.flush_interval):
            try:
                self.flush_all_stages()
            except Exception as exc:  # noqa: BLE001
                print(f"[gateway] periodic flush error: {exc!r}", flush=True)

    def _close_session(self, session: Session) -> None:
        with self.stream_lock:
            self.registry.discard(session)
        # Clean EOF: persist whatever is still in this connection's stage.
        if session.client_id is not None and not self.stop_event.is_set():
            try:
                self.flush_session_stage(session)
            except Exception as exc:  # noqa: BLE001
                print(f"[gateway] EOF flush error: {exc!r}", flush=True)
        session.close()

    # ------------------------------------------------------------- command feed
    def emit(self, count: int = 1, payload_factory=None) -> List[int]:
        """Persist and fan out ``count`` new commands. Returns their seqs."""
        if payload_factory is None:
            def payload_factory(seq: int) -> Dict[str, Any]:
                return {
                    "command": f"CMD-{seq:06d}",
                    "seq": seq,
                    "kind": "demo-command",
                    "marker": f"payload-{seq:04d}",
                }

        seqs: List[int] = []
        with self.stream_lock:
            for _ in range(max(0, int(count))):
                seq = self.commands.add(payload_factory)
                seqs.append(seq)
                rec = self.commands.get(seq)
                message = {"type": "command", "seq": seq, "payload": rec["payload"]}
                for session in list(self.registry):
                    session.send(message)
        return seqs

    # ------------------------------------------------------------- control plane
    def _handle_control_conn(self, conn: socket.socket) -> None:
        try:
            reader = conn.makefile("r", encoding="utf-8")
            for raw_line in reader:
                line = raw_line.strip()
                if not line:
                    continue
                try:
                    msg = decode(line)
                except (ValueError, json.JSONDecodeError) as exc:
                    conn.sendall(encode({"ok": False, "error": f"bad_json: {exc}"}))
                    continue
                try:
                    response = self.handle_control(msg)
                except Exception as exc:  # noqa: BLE001
                    response = {"ok": False, "error": repr(exc)}
                try:
                    conn.sendall(encode(response))
                except OSError:
                    return
        except OSError:
            pass
        finally:
            try:
                conn.close()
            except OSError:
                pass

    def handle_control(self, msg: Dict[str, Any]) -> Dict[str, Any]:
        op = msg.get("op")
        if op == "ping":
            return {"ok": True, "pong": time.time()}
        if op == "emit":
            count = int(msg.get("count", 1))
            payload_bytes = int(msg.get("payload_bytes", 0))
            if payload_bytes > 0:
                pad = "x" * payload_bytes

                def factory(seq: int, _pad: str = pad) -> Dict[str, Any]:
                    return {"command": f"CMD-{seq:06d}", "seq": seq, "pad": _pad}
            else:
                factory = None
            seqs = self.emit(count, factory)
            return {"ok": True, "seqs": seqs, "count": len(seqs), "high_water": self.commands.high_water}
        if op == "flush_acks":
            n = self.flush_all_stages()
            return {"ok": True, "flushed_entries": n}
        if op == "state":
            with self.stream_lock:
                sessions = [
                    {
                        "sid": s.sid,
                        "client_id": s.client_id,
                        "protocol": s.protocol,
                        "stage_entries": len(s.stage),
                        "alive": not s.closed,
                    }
                    for s in sorted(self.registry, key=lambda x: x.sid)
                ]
            return {
                "ok": True,
                "high_water": self.commands.high_water,
                "ack_backend": self.ack_backend,
                "sessions": sessions,
                "acks": self.acks.stats(),
                "pid": os.getpid(),
            }
        if op == "shutdown":
            self.request_stop()
            return {"ok": True, "shutdown": True}
        return {"ok": False, "error": f"unknown control op {op!r}"}


def build_arg_parser():
    import argparse

    parser = argparse.ArgumentParser(description="Pointwise-delivery gateway")
    parser.add_argument("--state-dir", required=True, help="directory for durable logs/state")
    parser.add_argument("--addr-file", default=None, help="where to write addr.json (default: state-dir/addr.json)")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=0, help="client listener port (0 = ephemeral)")
    parser.add_argument("--control-port", type=int, default=0, help="control listener port (0 = ephemeral)")
    parser.add_argument("--ack-backend", choices=["bitmap", "contiguous"], default="bitmap")
    parser.add_argument("--flush-interval", type=float, default=2.0, help="periodic stage flush seconds")
    parser.add_argument("--flush-threshold", type=int, default=64, help="flush stage after N entries")
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    args = build_arg_parser().parse_args(argv)
    server = GatewayServer(
        state_dir=args.state_dir,
        addr_file=args.addr_file,
        host=args.host,
        port=args.port,
        control_port=args.control_port,
        ack_backend=args.ack_backend,
        flush_interval=args.flush_interval,
        flush_threshold=args.flush_threshold,
    )
    addr = server.start()
    print(
        f"[gateway] listening client={addr['host']}:{addr['port']} "
        f"control={addr['control_port']} backend={addr['ack_backend']} pid={addr['pid']}",
        flush=True,
    )

    def _handle_signal(signum, _frame):  # noqa: ANN001
        print(f"[gateway] received signal {signum}, draining and stopping", flush=True)
        server.request_stop()

    signal.signal(signal.SIGTERM, _handle_signal)
    signal.signal(signal.SIGINT, _handle_signal)

    try:
        while not server.stop_event.is_set():
            server.stop_event.wait(0.2)
    finally:
        server.shutdown()
        print("[gateway] stopped cleanly", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
