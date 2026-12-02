"""Unit + in-process integration tests for the gateway layers."""

from __future__ import annotations

import json
import shutil
import socket
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from gateway.ackstore import BitmapAckStore, ContiguousAckStore  # noqa: E402
from gateway.client import ReconnectingClient  # noqa: E402
from gateway.cost import Episode, evaluate_trace, plan_episode, contiguous_frontier  # noqa: E402
from gateway.commandlog import CommandLog  # noqa: E402
from gateway.protocol import decode, encode  # noqa: E402
from gateway.server import GatewayServer  # noqa: E402
from gateway.stage import AckStage  # noqa: E402


class ProtocolTests(unittest.TestCase):
    def test_roundtrip_line(self):
        msg = {"type": "ack", "seqs": [1, 2, 3], "mid": "m1"}
        line = encode(msg)
        self.assertTrue(line.endswith(b"\n"))
        self.assertEqual(decode(line), msg)

    def test_socket_framing(self):
        a, b = socket.socketpair()
        try:
            a.sendall(encode({"type": "ping"}) + encode({"type": "pong"}))
            reader = b.makefile("r", encoding="utf-8")
            self.assertEqual(decode(reader.readline())["type"], "ping")
            self.assertEqual(decode(reader.readline())["type"], "pong")
        finally:
            a.close()
            b.close()


class CommandLogTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="cmdlog-"))

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_append_and_reload(self):
        path = self.tmp / "commands.log"
        log = CommandLog(path)
        s1 = log.add(lambda seq: {"v": f"c{seq}"})
        s2 = log.add(lambda seq: {"v": f"c{seq}"})
        self.assertEqual((s1, s2), (1, 2))
        log.close()
        log2 = CommandLog(path)
        self.assertEqual(log2.high_water, 2)
        self.assertEqual(log2.get(2)["payload"]["v"], "c2")
        log2.close()


class BitmapStoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="bitmap-"))

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_point_range_overlap_and_reload(self):
        store = BitmapAckStore(self.tmp / "ack")
        r1 = store.commit("c1", [{"kind": "point", "seqs": [1, 2, 4]}])
        self.assertEqual(r1[0]["newly"], [1, 2, 4])
        self.assertEqual(r1[0]["overlap"], [])
        r2 = store.commit("c1", [{"kind": "range", "upto": 5}])
        # range 1..5: 1,2,4 already set -> overlap; 3,5 newly
        self.assertEqual(r2[0]["newly"], [3, 5])
        self.assertEqual(r2[0]["overlap"], [1, 2, 4])
        r3 = store.commit("c1", [{"kind": "point", "seqs": [2, 5]}])
        self.assertEqual(r3[0]["newly"], [])
        self.assertEqual(sorted(r3[0]["overlap"]), [2, 5])
        self.assertEqual(store.pending("c1", 10), [6, 7, 8, 9, 10])
        self.assertEqual(store.frontier("c1"), 5)
        store.snapshot_all()
        self.assertEqual((self.tmp / "ack" / "bitmaps").glob("*.bin") and
                         list((self.tmp / "ack" / "bitmaps").glob("*.bin"))[0].stat().st_size, 1)
        store.close()

        # Reload from journal: exact state survives.
        store2 = BitmapAckStore(self.tmp / "ack")
        self.assertEqual(store2.confirmed("c1"), {1, 2, 3, 4, 5})
        self.assertEqual(store2.pending("c1", 10), [6, 7, 8, 9, 10])
        store2.close()

    def test_large_bitmap_size(self):
        store = BitmapAckStore(self.tmp / "ack")
        store.commit("big", [{"kind": "point", "seqs": list(range(1, 100001))}])
        store.snapshot_all()
        bins = list((self.tmp / "ack" / "bitmaps").glob("*.bin"))
        self.assertEqual(sum(p.stat().st_size for p in bins), 12500)
        store.close()


class ContiguousStoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="cursor-"))

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_cursor_persists_and_suffix(self):
        store = ContiguousAckStore(self.tmp / "ack-cursor")
        store.commit("old", [{"kind": "range", "upto": 4}])
        store.commit("old", [{"kind": "range", "upto": 10}])
        self.assertEqual(store.frontier("old"), 10)
        self.assertEqual(store.pending("old", 20), list(range(11, 21)))
        store.close()
        store2 = ContiguousAckStore(self.tmp / "ack-cursor")
        self.assertEqual(store2.frontier("old"), 10)
        # pointwise acks are not representable by a scalar store
        res = store2.commit("old", [{"kind": "point", "seqs": [15, 16]}])[0]
        self.assertTrue(res.get("ignored"))
        self.assertEqual(store2.frontier("old"), 10)
        store2.close()


class StageTests(unittest.TestCase):
    def test_drain_is_one_shot_and_ordered(self):
        stage = AckStage()
        e1 = stage.add({"kind": "point", "seqs": [1]}, mid="m1")
        e2 = stage.add({"kind": "range", "upto": 3}, mid="m2")
        self.assertEqual(len(stage), 2)
        drained = stage.drain()
        self.assertEqual([e.entry_id for e in drained], [e1.entry_id, e2.entry_id])
        self.assertEqual(len(stage), 0)
        self.assertEqual(stage.drain(), [])


class CostModelTests(unittest.TestCase):
    def test_bitmap_exact_on_gaps(self):
        ep = Episode("gap", 12, frozenset({1, 2, 3, 4, 5, 7, 9, 10}), cursor=3)
        bm = plan_episode(ep, "bitmap")
        self.assertEqual(bm.replay_seqs, [6, 8, 11, 12])
        self.assertEqual((bm.confirmed_resent, bm.gap_skipped), (0, 0))

        prefix = plan_episode(ep, "contiguous_prefix")
        self.assertEqual(prefix.replay_seqs, [6, 7, 8, 9, 10, 11, 12])
        self.assertEqual(prefix.confirmed_resent, 3)  # 7, 9, 10
        self.assertEqual(prefix.gap_skipped, 0)

        wire = plan_episode(ep, "contiguous_wire")
        self.assertEqual(wire.replay_seqs, list(range(4, 13)))
        self.assertEqual(wire.confirmed_resent, 5)  # 4,5,7,9,10

        unsafe = plan_episode(ep, "cursor_max_unsafe")
        self.assertEqual(unsafe.replay_seqs, [11, 12])
        self.assertEqual(unsafe.gap_skipped, 2)  # 6, 8

    def test_contiguous_prefix_helper(self):
        self.assertEqual(contiguous_frontier({1, 2, 3, 5}), 3)
        self.assertEqual(contiguous_frontier(set()), 0)

    def test_trace_aggregation(self):
        rows = evaluate_trace("t", [Episode("e", 5, frozenset({1, 2, 4}), cursor=2)], payload_bytes=10)
        by = {r["backend"]: r for r in rows}
        self.assertEqual(by["bitmap"]["resend_messages"], 2)  # 3,5
        self.assertEqual(by["bitmap"]["resend_bytes"], 20)
        self.assertEqual(by["cursor_max_unsafe"]["gap_skipped"], 1)  # seq 3 <= max=4


class EndToEndInProcessTests(unittest.TestCase):
    """Real TCP loopback: GatewayServer in threads + ReconnectingClient."""

    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="e2e-"))
        self.server = GatewayServer(
            state_dir=self.tmp / "state",
            host="127.0.0.1",
            port=0,
            control_port=0,
            ack_backend="bitmap",
            flush_interval=100,
            flush_threshold=100_000,
        )
        self.addr = self.server.start()

    def tearDown(self):
        self.client_close()
        self.server.shutdown()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def client_close(self):
        if getattr(self, "client", None) is not None:
            self.client.close()
            self.client = None

    def _client(self, cid, protocol="v2"):
        self.client = ReconnectingClient(
            client_id=cid,
            protocol=protocol,
            endpoint=lambda: ("127.0.0.1", self.addr["port"]),
            state_path=self.tmp / f"{cid}.json",
            backoff=0.05,
        ).start()
        self.client.wait_welcomes(1, timeout=10)
        return self.client

    def _ctrl(self):
        from harness.gateway_proc import ControlClient

        return ControlClient(self.addr["control_port"])

    def test_v2_gap_replay_after_reconnect(self):
        client = self._client("e2e-v2", "v2")
        ctrl = self._ctrl()
        ctrl.emit(6)
        client.wait_received(list(range(1, 7)), timeout=10, epoch=client.welcomes[0]["_connection_no"])
        mid = client.ack_points([1, 2, 4])
        client.wait_staged(mid)
        ctrl.flush_acks()
        client.wait_flushed(mid)

        client.drop()
        w = client.wait_welcomes(2, timeout=10)
        self.assertEqual(w["replay_seqs"], [3, 5, 6])
        client.wait_received([3, 5, 6], timeout=10, epoch=w["_connection_no"])

    def test_v1_contiguous_replay(self):
        client = self._client("e2e-v1", "v1")
        ctrl = self._ctrl()
        ctrl.emit(4)
        client.wait_received(list(range(1, 5)), timeout=10, epoch=1)
        mid = client.ack_range(2)
        client.wait_staged(mid)
        ctrl.flush_acks()
        client.wait_flushed(mid)
        client.drop()
        w = client.wait_welcomes(2, timeout=10)
        self.assertEqual(w["protocol"], "v1")
        self.assertEqual(w["replay_seqs"], [3, 4])

    def test_cross_version_shared_state(self):
        client = self._client("e2e-cv", "v1")
        ctrl = self._ctrl()
        ctrl.emit(5)
        client.wait_received(list(range(1, 6)), timeout=10, epoch=1)
        mid = client.ack_range(2)
        client.wait_staged(mid)
        ctrl.flush_acks()
        client.wait_flushed(mid)
        client.switch_protocol("v2")
        w = client.wait_welcomes(2, timeout=10)
        self.assertEqual(w["protocol"], "v2")
        self.assertEqual(w["replay_seqs"], [3, 4, 5])

    def test_mixed_v1_v2_clients_coexist(self):
        """Old range client and new pointwise client on one gateway, isolated state."""
        old = ReconnectingClient(
            client_id="mix-old", protocol="v1",
            endpoint=lambda: ("127.0.0.1", self.addr["port"]),
            state_path=self.tmp / "mix-old.json", backoff=0.05,
        ).start()
        new = ReconnectingClient(
            client_id="mix-new", protocol="v2",
            endpoint=lambda: ("127.0.0.1", self.addr["port"]),
            state_path=self.tmp / "mix-new.json", backoff=0.05,
        ).start()
        self.client = new  # tearDown closes the newest; close old explicitly below
        try:
            old.wait_welcomes(1, timeout=10)
            new.wait_welcomes(1, timeout=10)
            ctrl = self._ctrl()
            ctrl.emit(8)
            old.wait_received(list(range(1, 9)), timeout=10, epoch=1)
            new.wait_received(list(range(1, 9)), timeout=10, epoch=1)

            m_old = old.ack_range(3)
            old.wait_staged(m_old)
            m_new = new.ack_points([1, 2, 4, 6])
            new.wait_staged(m_new)
            ctrl.flush_acks()
            old.wait_flushed(m_old)
            new.wait_flushed(m_new)

            old.drop()
            new.drop()
            w_old = old.wait_welcomes(2, timeout=10)
            w_new = new.wait_welcomes(2, timeout=10)
            self.assertEqual(w_old["protocol"], "v1")
            self.assertEqual(w_old["replay_seqs"], [4, 5, 6, 7, 8])
            self.assertEqual(w_new["protocol"], "v2")
            self.assertEqual(w_new["replay_seqs"], [3, 5, 7, 8])
        finally:
            old.close()
            new.close()
            self.client = None


if __name__ == "__main__":
    unittest.main(verbosity=2)
