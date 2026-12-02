"""Subprocess lifecycle for real end-to-end demos.

The demo drives a *real* gateway process (``python -m gateway.server``) over
TCP, so ``kill -9`` is a genuine process restart with an in-memory stage loss
boundary and journal-backed recovery.
"""

from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, Optional

from gateway.protocol import encode

ROOT = Path(__file__).resolve().parent.parent


def free_port() -> int:
    """Ask the OS for a free TCP port (race-tolerant in this sandbox)."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])
    finally:
        sock.close()


class ControlClient:
    """Tiny JSON-lines client for the gateway control plane."""

    def __init__(self, port: int, host: str = "127.0.0.1", timeout: float = 5.0):
        self.host = host
        self.port = port
        self.timeout = timeout

    def call(self, op: Dict[str, Any], timeout: Optional[float] = None) -> Dict[str, Any]:
        payload = dict(op)
        with socket.create_connection((self.host, self.port), timeout=timeout or self.timeout) as conn:
            conn.sendall(encode(payload))
            reader = conn.makefile("r", encoding="utf-8")
            line = reader.readline()
        if not line:
            raise ConnectionError(f"control plane returned nothing for {payload.get('op')}")
        return json.loads(line)

    def emit(self, count: int, payload_bytes: int = 0) -> Dict[str, Any]:
        return self.call({"op": "emit", "count": count, "payload_bytes": payload_bytes})

    def flush_acks(self) -> int:
        return int(self.call({"op": "flush_acks"})["flushed_entries"])

    def state(self) -> Dict[str, Any]:
        return self.call({"op": "state"})


@dataclass
class GatewayHandle:
    run_dir: Path
    proc: subprocess.Popen
    port: int
    control_port: int
    addr_path: Path
    log_path: Path
    log_fh: Any
    backend: str = "bitmap"
    flush_interval: float = 30.0
    flush_threshold: int = 100_000

    # ------------------------------------------------------------------ start
    @classmethod
    def start(
        cls,
        run_dir: str | Path,
        *,
        backend: str = "bitmap",
        port: Optional[int] = None,
        control_port: Optional[int] = None,
        flush_interval: float = 30.0,
        flush_threshold: int = 100_000,
        extra_args: Optional[list[str]] = None,
    ) -> "GatewayHandle":
        run_dir = Path(run_dir)
        run_dir.mkdir(parents=True, exist_ok=True)
        state_dir = run_dir / "state"
        state_dir.mkdir(parents=True, exist_ok=True)
        addr_path = run_dir / "addr.json"
        if addr_path.exists():
            addr_path.unlink()

        port = port or free_port()
        control_port = control_port or free_port()
        log_path = run_dir / "gateway.log"
        log_fh = open(log_path, "ab", buffering=0)
        log_fh.write(
            f"\n===== gateway start {time.strftime('%Y-%m-%d %H:%M:%S')} "
            f"backend={backend} port={port} control={control_port} "
            f"flush_interval={flush_interval} threshold={flush_threshold} =====\n".encode()
        )

        env = os.environ.copy()
        env["PYTHONPATH"] = str(ROOT) + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
        env["PYTHONUNBUFFERED"] = "1"

        cmd = [
            sys.executable,
            "-m",
            "gateway.server",
            "--state-dir",
            str(state_dir),
            "--addr-file",
            str(addr_path),
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--control-port",
            str(control_port),
            "--ack-backend",
            backend,
            "--flush-interval",
            str(flush_interval),
            "--flush-threshold",
            str(flush_threshold),
        ]
        if extra_args:
            cmd.extend(extra_args)

        proc = subprocess.Popen(
            cmd,
            cwd=str(ROOT),
            stdout=log_fh,
            stderr=subprocess.STDOUT,
            env=env,
            # New process group so we can signal the gateway itself only.
            start_new_session=True,
        )
        handle = cls(
            run_dir=run_dir,
            proc=proc,
            port=port,
            control_port=control_port,
            addr_path=addr_path,
            log_path=log_path,
            log_fh=log_fh,
            backend=backend,
            flush_interval=flush_interval,
            flush_threshold=flush_threshold,
        )
        handle.wait_ready()
        return handle

    def wait_ready(self, timeout: float = 15.0) -> Dict[str, Any]:
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.proc.poll() is not None:
                tail = self.log_tail(40)
                raise RuntimeError(f"gateway exited early with code {self.proc.returncode}\n{tail}")
            if self.addr_path.exists():
                try:
                    addr = json.loads(self.addr_path.read_text(encoding="utf-8"))
                    if addr.get("port") == self.port:
                        # Probe the control port.
                        with socket.create_connection(("127.0.0.1", self.control_port), timeout=1):
                            pass
                        return addr
                except (json.JSONDecodeError, OSError):
                    pass
            time.sleep(0.05)
        raise TimeoutError(f"gateway did not become ready within {timeout}s; log:\n{self.log_tail(40)}")

    # ------------------------------------------------------------------ access
    def control(self) -> ControlClient:
        return ControlClient(self.control_port)

    def endpoint(self):
        """Endpoint callable for ReconnectingClient (stable fixed port)."""
        return lambda: ("127.0.0.1", self.port)

    def log_tail(self, lines: int = 30) -> str:
        try:
            text = self.log_path.read_text(encoding="utf-8", errors="replace")
            return "\n".join(text.splitlines()[-lines:])
        except OSError:
            return "<no gateway log>"

    def read_addr(self) -> Dict[str, Any]:
        return json.loads(self.addr_path.read_text(encoding="utf-8"))

    # ----------------------------------------------------------------- shutdown
    def kill_hard(self, timeout: float = 10.0) -> None:
        """SIGKILL the gateway: in-memory staged acks are lost, no flush."""
        if self.proc.poll() is None:
            os.killpg(os.getpgid(self.proc.pid), signal.SIGKILL)
            try:
                self.proc.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=timeout)
        self._close_log()

    def stop_graceful(self, timeout: float = 12.0) -> int:
        """SIGTERM: gateway drains stages, snapshots bitmaps and exits 0."""
        if self.proc.poll() is None:
            os.killpg(os.getpgid(self.proc.pid), signal.SIGTERM)
            try:
                self.proc.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                self.kill_hard()
                raise RuntimeError("gateway did not exit on SIGTERM; killed")
        code = self.proc.returncode
        self._close_log()
        return int(code if code is not None else -1)

    def _close_log(self) -> None:
        try:
            self.log_fh.close()
        except Exception:  # noqa: BLE001
            pass

    def ensure_stopped(self) -> None:
        try:
            if self.proc.poll() is None:
                self.kill_hard()
        except Exception:  # noqa: BLE001
            pass
        self._close_log()
