"""End-to-end demonstration driver.

Runs three acceptance scenarios against a **real gateway subprocess** and
produces ``output/demo/results.json`` + ``output/demo/report.md``:

1. ``restart``        - gateway SIGKILL (staged acks lost) vs SIGTERM
                        (stage flushed): persistent acks survive restart,
                        exact gap replay, no resend of durable acks.
2. ``cross-version``  - same client id reconnects as v1 -> v2 -> v2 -> v1;
                        shared bitmap state, protocol adaptation and the
                        contiguous-dialect overlap tax.
3. ``overlap``        - overlapping point/range ack batches, duplicate acks
                        and retried ranges merge idempotently; replay stays
                        exact.

The bitmap-vs-contiguous benchmark is executed and its artifacts linked into
the report.  Exit code is 1 if any assertion fails.
"""

from __future__ import annotations

import json
import shutil
import sys
import threading
import time
import traceback
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from gateway.client import ReconnectingClient  # noqa: E402
from harness.benchmark import run_benchmark  # noqa: E402
from harness.gateway_proc import GatewayHandle, free_port  # noqa: E402

OUTPUT_DIR = ROOT / "output"
DEMO_DIR = OUTPUT_DIR / "demo"


class Reporter:
    def __init__(self) -> None:
        self.transcript: List[str] = []
        self.checks: List[Dict[str, Any]] = []
        self._print_lock = threading.Lock()
        self.all_passed = True

    def emit(self, text: str = "") -> None:
        with self._print_lock:
            print(text, flush=True)
            self.transcript.append(text)

    def banner(self, title: str) -> None:
        line = "=" * 78
        self.emit()
        self.emit(line)
        self.emit(f"  {title}")
        self.emit(line)

    def step(self, text: str) -> None:
        self.emit(f"\n▸ {text}")

    def client_log(self, name: str, text: str) -> None:
        self.emit(f"    [{name}] {text}")

    def check(self, scenario: str, name: str, ok: bool, detail: str = "") -> bool:
        self.checks.append(
            {"scenario": scenario, "name": name, "ok": bool(ok), "detail": detail}
        )
        if not ok:
            self.all_passed = False
        mark = "PASS" if ok else "FAIL"
        self.emit(f"    [{mark}] {name}" + (f" — {detail}" if detail else ""))
        return bool(ok)

    def write_transcript(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("\n".join(self.transcript) + "\n", encoding="utf-8")


# --------------------------------------------------------------------- helpers
def make_client(
    rep: Reporter,
    run_dir: Path,
    client_id: str,
    protocol: str,
    port: int,
) -> ReconnectingClient:
    state_path = run_dir / "client-state" / f"{client_id}.json"

    def on_command(msg: Dict[str, Any], client: ReconnectingClient) -> None:
        rec = client.received[-1] if client.received else {}
        rep.client_log(
            client_id,
            f"收到 command seq={msg.get('seq')} epoch={rec.get('epoch')} "
            f"dup={rec.get('duplicate')} payload={msg.get('payload', {}).get('command')}",
        )

    client = ReconnectingClient(
        client_id=client_id,
        protocol=protocol,
        endpoint=lambda: ("127.0.0.1", port),
        state_path=state_path,
        on_command=on_command,
        name=client_id,
        backoff=0.2,
    )
    client.start()
    welcome = client.wait_welcomes(1, timeout=20)
    rep.client_log(client_id, f"已连接并完成 hello（protocol={welcome['protocol']}）")
    return client


def durable_point(client: ReconnectingClient, ctrl, seqs: List[int]) -> Dict[str, Any]:
    mid = client.ack_points(seqs)
    client.wait_staged(mid, timeout=5)
    ctrl.flush_acks()
    return client.wait_flushed(mid, timeout=10)


def staged_point(client: ReconnectingClient, seqs: List[int]) -> str:
    mid = client.ack_points(seqs)
    client.wait_staged(mid, timeout=5)
    return mid


def durable_range(client: ReconnectingClient, ctrl, upto: int) -> Dict[str, Any]:
    mid = client.ack_range(upto)
    client.wait_staged(mid, timeout=5)
    ctrl.flush_acks()
    return client.wait_flushed(mid, timeout=10)


def stop_handle(handle: Optional[GatewayHandle], rep: Reporter, label: str) -> None:
    if handle is None:
        return
    try:
        code = handle.stop_graceful(timeout=12)
        rep.emit(f"    [gateway:{label}] SIGTERM 优雅退出 code={code}")
    except Exception as exc:  # noqa: BLE001
        rep.emit(f"    [gateway:{label}] 优雅停止失败，强制清理: {exc!r}")
        handle.ensure_stopped()


# =============================================================== scenario 1
def scenario_restart(rep: Reporter) -> Dict[str, Any]:
    sid = "restart"
    rep.banner("场景 1 / 进程重启：持久确认 vs 连接内暂存（SIGKILL 与 SIGTERM 对比）")
    run_dir = DEMO_DIR / sid
    run_dir.mkdir(parents=True, exist_ok=True)
    port, cport = free_port(), free_port()
    evidence: Dict[str, Any] = {"port": port}
    gw: Optional[GatewayHandle] = None

    try:
        rep.step(f"启动网关子进程（bitmap 后端，端口 {port}，flush 间隔 30s/阈值 10 万 = 演示期不自动刷盘）")
        gw = GatewayHandle.start(
            run_dir, port=port, control_port=cport, backend="bitmap",
            flush_interval=30.0, flush_threshold=100_000,
        )
        ctrl = gw.control()
        client = make_client(rep, run_dir, "c-restart", "v2", port)
        w1 = client.welcomes[0]
        epoch1 = w1["_connection_no"]

        rep.step("控制面注入命令 1..12，客户端应全部收到")
        emitted = ctrl.emit(12)["seqs"]
        evidence["emitted_initial"] = emitted
        client.wait_received(list(range(1, 13)), timeout=10, epoch=epoch1)
        rep.check(sid, "12 条命令全部投递到在线客户端", emitted == list(range(1, 13)))

        rep.step("持久确认 P={1,2,3,4,5,7,9}（逐条 ack → 强制 flush → 收到 ack_flushed）")
        p_set = [1, 2, 3, 4, 5, 7, 9]
        ev_p = durable_point(client, ctrl, p_set)
        rep.check(
            sid, "P 批次落盘：newly 恰为 P，无重叠",
            ev_p["result"]["newly"] == p_set and ev_p["result"]["overlap"] == [],
            f"newly={ev_p['result']['newly']}",
        )

        rep.step("仅暂存不刷盘 S={8,11}（只等 ack_staged，不触发 flush）")
        s_set = [8, 11]
        mid_s = staged_point(client, s_set)
        staged_ok = mid_s in client.staged and mid_s not in client.flushed
        rep.check(sid, "S 批次停留在连接内 AckStage（未持久化）", staged_ok, f"mid={mid_s}")

        rep.step("SIGKILL -9 强杀网关（模拟进程崩溃，暂存层随进程消失）")
        gw.kill_hard()
        rep.emit("    [driver] 网关进程已被 SIGKILL")
        gw = None

        rep.step("用同一 state 目录重启网关（重放 commands.log 与 ack.journal）")
        gw2 = GatewayHandle.start(
            run_dir, port=port, control_port=cport, backend="bitmap",
            flush_interval=30.0, flush_threshold=100_000,
        )
        ctrl2 = gw2.control()
        w2 = client.wait_welcomes(2, timeout=25)
        epoch2 = w2["_connection_no"]
        replay_after_crash = list(w2["replay_seqs"])
        evidence["replay_after_sigkill"] = replay_after_crash
        expected_crash_replay = [6, 8, 10, 11, 12]
        rep.check(
            sid,
            "崩溃重启后重放集合 = 1..12 \\ 已持久化P = {6,8,10,11,12}",
            replay_after_crash == expected_crash_replay,
            f"实际={replay_after_crash}",
        )
        rep.check(
            sid,
            "已持久化的 P={1..5,7,9} 一条都没有重发（不反复重发已确认）",
            set(replay_after_crash).isdisjoint(set(p_set)),
        )
        client.wait_received(expected_crash_replay, timeout=10, epoch=epoch2)
        dup_epoch2 = {
            r["seq"]: r["duplicate"]
            for r in client.received
            if r["epoch"] == epoch2 and r["seq"] in expected_crash_replay
        }
        rep.check(
            sid,
            "客户端本地去重把重放的 5 条全部识别为重复投递（at-least-once 幂等）",
            all(dup_epoch2.values()) and set(dup_epoch2) == set(expected_crash_replay),
            f"dup 标记={dup_epoch2}",
        )

        rep.step("客户端对重放的 {6,8,10,11,12} 重新逐条确认并落盘，状态收敛到 1..12")
        ev_conv = durable_point(client, ctrl2, expected_crash_replay)
        rep.check(sid, "重放 ack 全部 newly 落盘", ev_conv["result"]["newly"] == expected_crash_replay)
        state1 = ctrl2.state()
        conf_cr = state1["acks"]["c-restart"]["confirmed_count"]
        evidence["confirmed_after_recovery"] = conf_cr
        rep.check(sid, "持久确认计数 = 12", conf_cr == 12, f"confirmed_count={conf_cr}")

        rep.step("主动断开客户端连接再重连：应得到空重放")
        client.drop()
        w3 = client.wait_welcomes(3, timeout=15)
        rep.check(sid, "全部确认后重连 replay_seqs=[]", w3["replay_seqs"] == [], f"replay={w3['replay_seqs']}")
        epoch3 = w3["_connection_no"]

        rep.step("再注入命令 13..18；对 {13,14,15} 只做连接内暂存")
        emitted2 = ctrl2.emit(6)["seqs"]
        evidence["emitted_second"] = emitted2
        client.wait_received(list(range(13, 19)), timeout=10, epoch=epoch3)
        mid_graceful = staged_point(client, [13, 14, 15])
        rep.check(sid, "{13,14,15} 处于暂存未持久化", mid_graceful in client.staged and mid_graceful not in client.flushed)

        rep.step("SIGTERM 优雅停止网关：关闭流程应 flush 所有连接暂存并快照位图")
        code = gw2.stop_graceful(timeout=12)
        rep.emit(f"    [driver] 网关 SIGTERM 退出码={code}")
        gw2 = None

        rep.step("再次重启网关；客户端自动重连")
        gw3 = GatewayHandle.start(
            run_dir, port=port, control_port=cport, backend="bitmap",
            flush_interval=30.0, flush_threshold=100_000,
        )
        ctrl3 = gw3.control()
        w4 = client.wait_welcomes(4, timeout=25)
        epoch4 = w4["_connection_no"]
        replay_after_graceful = list(w4["replay_seqs"])
        evidence["replay_after_sigterm"] = replay_after_graceful
        rep.check(
            sid,
            "优雅停止已把暂存的 {13,14,15} 落盘：重启后只重放真正未确认的 {16,17,18}",
            replay_after_graceful == [16, 17, 18],
            f"实际={replay_after_graceful}",
        )
        client.wait_received([16, 17, 18], timeout=10, epoch=epoch4)
        durable_point(client, ctrl3, [16, 17, 18])

        rep.step("最后一次断开重连，验证流完全收敛")
        client.drop()
        w5 = client.wait_welcomes(5, timeout=15)
        rep.check(sid, "1..18 全部持久确认后重连 replay_seqs=[]", w5["replay_seqs"] == [])

        final_state = ctrl3.state()
        evidence["final_state"] = {
            k: v for k, v in final_state["acks"].items() if k != "__journal__"
        }
        client.close()
        stop_handle(gw3, rep, "restart-final")
        gw = None
        # gw3 的 SIGTERM 关闭流程已写入最终 packed-bitmap 快照（1..18 全确认）。
        bitmap_files = list((run_dir / "state" / "ack" / "bitmaps").glob("*.bin"))
        bitmap_bytes = sum(p.stat().st_size for p in bitmap_files)
        evidence["bitmap_snapshot_bytes"] = bitmap_bytes
        rep.check(
            sid,
            "最终位图快照：18 条命令仅占 ceil(18/8)=3 字节（1 bit/命令）",
            bitmap_bytes == 3,
            f"files={[p.name for p in bitmap_files]} bytes={bitmap_bytes}",
        )
        return {"id": sid, "title": "进程重启 + 暂存/持久分离", "passed": True, "evidence": evidence}
    except Exception as exc:  # noqa: BLE001
        rep.check(sid, "场景执行无异常", False, f"{exc!r}\n{traceback.format_exc()}")
        evidence["error"] = traceback.format_exc()
        return {"id": sid, "title": "进程重启 + 暂存/持久分离", "passed": False, "evidence": evidence}
    finally:
        if gw is not None:
            gw.ensure_stopped()


# =============================================================== scenario 2
def scenario_cross_version(rep: Reporter) -> Dict[str, Any]:
    sid = "cross-version"
    rep.banner("场景 2 / 跨版本重连：v1 区间客户端 ↔ v2 逐条客户端共用持久确认")
    run_dir = DEMO_DIR / sid
    run_dir.mkdir(parents=True, exist_ok=True)
    port, cport = free_port(), free_port()
    evidence: Dict[str, Any] = {"port": port}
    gw: Optional[GatewayHandle] = None

    try:
        gw = GatewayHandle.start(
            run_dir, port=port, control_port=cport, backend="bitmap",
            flush_interval=30.0, flush_threshold=100_000,
        )
        ctrl = gw.control()

        rep.step("同一 client_id=cv-client 先以旧版协议 v1 连接（只发连续区间确认）")
        client = make_client(rep, run_dir, "cv-client", "v1", port)
        w1 = client.welcomes[0]
        rep.check(sid, "首个 hello 协商为 protocol=v1", w1["protocol"] == "v1")
        epoch1 = w1["_connection_no"]

        rep.step("注入 1..8；旧客户端处理前缀后发送 ack_range upto=3")
        ctrl.emit(8)
        client.wait_received(list(range(1, 9)), timeout=10, epoch=epoch1)
        ev_r1 = durable_range(client, ctrl, 3)
        rep.check(sid, "v1 区间 ack [1..3] 转成位图前缀", ev_r1["result"]["newly"] == [1, 2, 3])

        rep.step("断开并以新版协议 v2 重连（同一 client_id，模拟客户端升级）")
        client.switch_protocol("v2")
        w2 = client.wait_welcomes(2, timeout=15)
        epoch2 = w2["_connection_no"]
        rep.check(
            sid,
            "v1→v2 升级重连：网关按位图精确重放未确认的 {4,5,6,7,8}（区间确认被尊重）",
            w2["protocol"] == "v2" and w2["replay_seqs"] == [4, 5, 6, 7, 8],
            f"protocol={w2['protocol']} replay={w2['replay_seqs']}",
        )
        client.wait_received([4, 5, 6, 7, 8], timeout=10, epoch=epoch2)

        rep.step("注入 9..12；v2 客户端逐条确认 {4,5,7,9,10}，制造缺口 6,8,11,12 与确认孤岛 7,9,10")
        ctrl.emit(4)
        client.wait_received([9, 10, 11, 12], timeout=10, epoch=epoch2)
        ev_p = durable_point(client, ctrl, [4, 5, 7, 9, 10])
        rep.check(sid, "v2 逐条 ack 精确落盘（newly 与发送集合一致）",
                  ev_p["result"]["newly"] == [4, 5, 7, 9, 10])

        rep.step("v2 连接断开后以 v2 重连：必须精确重放缺口 {6,8,11,12}")
        client.drop()
        w3 = client.wait_welcomes(3, timeout=15)
        epoch3 = w3["_connection_no"]
        evidence["v2_reconnect_gaps"] = list(w3["replay_seqs"])
        rep.check(
            sid,
            "带缺口重连：replay={6,8,11,12}，不跳缺口、不重发已确认",
            w3["protocol"] == "v2" and w3["replay_seqs"] == [6, 8, 11, 12],
            f"replay={w3['replay_seqs']}",
        )
        client.wait_received([6, 8, 11, 12], timeout=10, epoch=epoch3)

        rep.step("回退为旧版协议 v1 重连（旧二进制/回滚）：网关按连续前沿 C=5 给连续后缀 6..12")
        client.switch_protocol("v1")
        w4 = client.wait_welcomes(4, timeout=15)
        replay_v1_fallback = list(w4["replay_seqs"])
        confirmed_before = {1, 2, 3, 4, 5, 7, 9, 10}
        overlap_resent = [s for s in replay_v1_fallback if s in confirmed_before]
        missing_exact = [6, 8, 11, 12]
        evidence["v1_fallback_replay"] = replay_v1_fallback
        evidence["v1_fallback_overlap_resent"] = overlap_resent
        rep.check(
            sid,
            "v1 回退重连拿到连续后缀 [6..12]：所有真实缺口 {6,8,11,12} 均被覆盖（不跳缺口）",
            w4["protocol"] == "v1" and replay_v1_fallback == [6, 7, 8, 9, 10, 11, 12]
            and all(s in replay_v1_fallback for s in missing_exact),
            f"replay={replay_v1_fallback}",
        )
        rep.check(
            sid,
            "量化旧协议兼容税：位图中已逐条确认的孤岛 {7,9,10} 被连续后缀保守重送（客户端去重兜底）",
            overlap_resent == [7, 9, 10],
            f"overlap_resent={overlap_resent}",
        )

        rep.step("旧客户端收齐连续流后发送重叠区间 ack_range upto=12")
        ev_r2 = durable_range(client, ctrl, 12)
        rep.check(
            sid,
            "重叠区间合并：newly={6,8,11,12}，overlap=此前已确认的 8 条",
            ev_r2["result"]["newly"] == [6, 8, 11, 12]
            and ev_r2["result"]["overlap"] == [1, 2, 3, 4, 5, 7, 9, 10],
            f"newly={ev_r2['result']['newly']} overlap={ev_r2['result']['overlap']}",
        )

        rep.step("再次切回 v2 重连：位图真值已全确认，重放为空")
        client.switch_protocol("v2")
        w5 = client.wait_welcomes(5, timeout=15)
        rep.check(sid, "区间合并后 v2 重连 replay_seqs=[]（两种协议看到同一持久状态）",
                  w5["replay_seqs"] == [], f"replay={w5['replay_seqs']}")

        final_state = ctrl.state()
        evidence["final_confirmed"] = final_state["acks"]["cv-client"]["confirmed_count"]
        rep.check(sid, "共享持久确认计数 = 12", evidence["final_confirmed"] == 12)
        client.close()
        stop_handle(gw, rep, "cross-version")
        gw = None
        return {"id": sid, "title": "跨版本重连", "passed": True, "evidence": evidence}
    except Exception as exc:  # noqa: BLE001
        rep.check(sid, "场景执行无异常", False, f"{exc!r}\n{traceback.format_exc()}")
        evidence["error"] = traceback.format_exc()
        return {"id": sid, "title": "跨版本重连", "passed": False, "evidence": evidence}
    finally:
        if gw is not None:
            gw.ensure_stopped()


# =============================================================== scenario 3
def scenario_overlap(rep: Reporter) -> Dict[str, Any]:
    sid = "overlap"
    rep.banner("场景 3 / 确认范围重叠：重叠区间、重复逐条 ack 与重试验证幂等合并")
    run_dir = DEMO_DIR / sid
    run_dir.mkdir(parents=True, exist_ok=True)
    port, cport = free_port(), free_port()
    evidence: Dict[str, Any] = {"port": port, "ack_results": []}
    gw: Optional[GatewayHandle] = None

    try:
        gw = GatewayHandle.start(
            run_dir, port=port, control_port=cport, backend="bitmap",
            flush_interval=30.0, flush_threshold=100_000,
        )
        ctrl = gw.control()
        client = make_client(rep, run_dir, "ov-client", "v2", port)
        epoch1 = client.welcomes[0]["_connection_no"]

        rep.step("注入 1..10")
        ctrl.emit(10)
        client.wait_received(list(range(1, 11)), timeout=10, epoch=epoch1)

        rep.step("批次 A：逐条 ack {1,2,3}")
        ev_a = durable_point(client, ctrl, [1, 2, 3])
        evidence["ack_results"].append({"batch": "A point[1,2,3]", "result": ev_a["result"]})
        rep.check(sid, "A：newly=[1,2,3]", ev_a["result"]["newly"] == [1, 2, 3])

        rep.step("批次 B：旧版区间 ack upto=5，与 A 的 {1,2,3} 重叠")
        ev_b = durable_range(client, ctrl, 5)
        evidence["ack_results"].append({"batch": "B range upto=5", "result": ev_b["result"]})
        rep.check(
            sid, "B：区间重叠 {1,2,3} 计入 overlap，仅新增 {4,5}",
            ev_b["result"]["newly"] == [4, 5] and ev_b["result"]["overlap"] == [1, 2, 3],
            f"newly={ev_b['result']['newly']} overlap={ev_b['result']['overlap']}",
        )

        rep.step("批次 C：重复逐条 ack {2,4}（at-least-once 重试）")
        ev_c = durable_point(client, ctrl, [2, 4])
        evidence["ack_results"].append({"batch": "C point[2,4] duplicate", "result": ev_c["result"]})
        rep.check(
            sid, "C：重复 ack 不改变状态，全部计为 overlap",
            ev_c["result"]["newly"] == [] and sorted(ev_c["result"]["overlap"]) == [2, 4],
        )

        rep.step("批次 D：更大的重叠区间 upto=7")
        ev_d = durable_range(client, ctrl, 7)
        evidence["ack_results"].append({"batch": "D range upto=7", "result": ev_d["result"]})
        rep.check(
            sid, "D：新增 {6,7}，overlap=[1..5]",
            ev_d["result"]["newly"] == [6, 7] and ev_d["result"]["overlap"] == [1, 2, 3, 4, 5],
        )

        rep.step("批次 E：逐条确认孤岛 {9}（8、10 仍是缺口）")
        ev_e = durable_point(client, ctrl, [9])
        evidence["ack_results"].append({"batch": "E point[9]", "result": ev_e["result"]})
        rep.check(sid, "E：newly=[9]", ev_e["result"]["newly"] == [9])

        state = ctrl.state()["acks"]["ov-client"]
        evidence["state_before_reconnect"] = state
        rep.check(
            sid, "持久状态 = 连续前缀 1..7 + 孤岛 9（confirmed=8, frontier=7）",
            state["confirmed_count"] == 8 and state["contiguous_frontier"] == 7,
            f"state={state}",
        )

        rep.step("重连：位图应只重放缺口 {8,10}（与所有重叠 ack 无关）")
        client.drop()
        w2 = client.wait_welcomes(2, timeout=15)
        epoch2 = w2["_connection_no"]
        evidence["replay_gaps"] = list(w2["replay_seqs"])
        rep.check(sid, "重放集合恰为 {8,10}", w2["replay_seqs"] == [8, 10], f"replay={w2['replay_seqs']}")
        client.wait_received([8, 10], timeout=10, epoch=epoch2)

        rep.step("确认缺口 {8,10}，随后重发旧的重叠区间 ack upto=7（重连后的 ack 重试）")
        ev_f = durable_point(client, ctrl, [8, 10])
        rep.check(sid, "缺口确认 newly=[8,10]", ev_f["result"]["newly"] == [8, 10])
        ev_g = durable_range(client, ctrl, 7)
        evidence["ack_results"].append({"batch": "G retried range upto=7", "result": ev_g["result"]})
        rep.check(
            sid, "重试的重叠区间全部命中 overlap=[1..7]，无新增、无报错",
            ev_g["result"]["newly"] == [] and ev_g["result"]["overlap"] == list(range(1, 8)),
        )

        rep.step("再次重连：全部 1..10 已确认，空重放")
        client.drop()
        w3 = client.wait_welcomes(3, timeout=15)
        rep.check(sid, "最终重连 replay_seqs=[]", w3["replay_seqs"] == [], f"replay={w3['replay_seqs']}")

        client.close()
        stop_handle(gw, rep, "overlap")
        gw = None
        return {"id": sid, "title": "确认范围重叠", "passed": True, "evidence": evidence}
    except Exception as exc:  # noqa: BLE001
        rep.check(sid, "场景执行无异常", False, f"{exc!r}\n{traceback.format_exc()}")
        evidence["error"] = traceback.format_exc()
        return {"id": sid, "title": "确认范围重叠", "passed": False, "evidence": evidence}
    finally:
        if gw is not None:
            gw.ensure_stopped()


# --------------------------------------------------------------------- report
def render_report(results: Dict[str, Any], bench: Dict[str, Any]) -> str:
    lines: List[str] = []
    lines.append("# 网关演示报告：新版逐条确认 × 旧版连续区间\n")
    lines.append(f"生成时间：{results['generated_at']}  ")
    lines.append(f"Python：{results['python']}  ")
    lines.append(f"总体结果：**{'全部断言通过 ✅' if results['all_passed'] else '存在失败断言 ❌'}**\n")

    lines.append("## 架构：三个分离的层\n")
    lines.append("```")
    lines.append("命令源/控制面 --emit--> CommandLog (commands.log, 每条 fsync)")
    lines.append("                              |")
    lines.append("                    GatewayServer (TCP + 控制端口)")
    lines.append("        +---------------------+----------------------+")
    lines.append("   v1 旧客户端                 v2 新客户端")
    lines.append("   ack_range upto=N           ack seqs=[...]")
    lines.append("        |                           |")
    lines.append("        v                           v")
    lines.append("   AckStage（连接内内存暂存，ack_staged）  <-- 随连接/进程消失")
    lines.append("        | flush（阈值/定时/控制面/EOF/SIGTERM）")
    lines.append("        v")
    lines.append("   BitmapAckStore（ack.journal append+fsync + bitmaps/*.bin 快照）")
    lines.append("   或 ContiguousAckStore（仅一个 upto 游标文件，作为对比基线）")
    lines.append("        |")
    lines.append("   重连 hello(client_id, protocol)")
    lines.append("   v2 -> exact_pending(bitmap)；v1 -> contiguous suffix(frontier)")
    lines.append("```\n")

    lines.append("## 场景结果\n")
    checks_by_scenario: Dict[str, List[Dict[str, Any]]] = {}
    for c in results.get("checks", []):
        checks_by_scenario.setdefault(c["scenario"], []).append(c)
    for sc in results["scenarios"]:
        sc_checks = checks_by_scenario.get(sc["id"], [])
        status = "✅ 通过" if sc["passed"] and all(c["ok"] for c in sc_checks) else "❌ 失败"
        lines.append(f"### {sc['id']} — {sc['title']} {status}\n")
        lines.append("| # | 断言 | 结果 | 证据 |")
        lines.append("|---:|---|---|---|")
        for i, c in enumerate(sc_checks, 1):
            detail = (c["detail"] or "").replace("|", "\\|").replace("\n", " ")
            if len(detail) > 160:
                detail = detail[:157] + "…"
            lines.append(
                f"| {i} | {c['name']} | {'PASS' if c['ok'] else 'FAIL'} | {detail} |"
            )
        ev = sc.get("evidence", {})
        interesting = {k: v for k, v in ev.items() if k not in ("port", "ack_results", "final_state")}
        if interesting:
            lines.append("")
            lines.append("<details><summary>关键证据数据</summary>\n")
            lines.append("```json")
            lines.append(json.dumps(interesting, indent=2, ensure_ascii=False, default=str)[:4000])
            lines.append("```")
            lines.append("\n</details>\n")

    lines.append("## 位图 vs 只保存连续位置：对比摘要\n")
    lines.append("完整表格与图表：[`../comparison.md`](../comparison.md)、"
                 "[`../comparison.csv`](../comparison.csv)、"
                 "[`../comparison-space.svg`](../comparison-space.svg)、"
                 "[`../comparison-resend.svg`](../comparison-resend.svg)。\n")
    lines.append("### 空间（真实落盘字节）\n")
    lines.append("| N | 位图字节 | 连续游标字节 | 倍数 |")
    lines.append("|---:|---:|---:|---:|")
    for r in bench["space"]:
        lines.append(f"| {r['n_commands']:,} | {r['bitmap_bytes']:,} | {r['contiguous_bytes']} | {r['space_ratio']}× |")
    lines.append("")
    lines.append("### 重送成本（按 trace 汇总；bitmap 列即本网关策略）\n")
    lines.append("| Trace | 策略 | 重送 | 已确认被重送 | 跳过缺口 |")
    lines.append("|---|---|---:|---:|---:|")
    label = {
        "bitmap": "位图(精确)",
        "contiguous_prefix": "连续位置(最优前缀)",
        "contiguous_wire": "连续位置(仅区间)",
        "cursor_max_unsafe": "max游标(不安全)",
    }
    for r in bench["cost"]:
        lines.append(
            f"| {r['trace']} | {label[r['backend']]} | {r['resend_messages']} | "
            f"{r['confirmed_resent']} | {r['gap_skipped']} |"
        )
    lines.append("")
    lines.append("![空间对比](../comparison-space.svg)\n")
    lines.append("![重送对比](../comparison-resend.svg)\n")
    lines.append("## 复现方式\n")
    lines.append("```bash")
    lines.append("bash run_demo.sh          # 运行全部三个场景 + 基准，生成 output/ 下全部产物")
    lines.append("python3 -m unittest discover -s tests -v   # 单元/集成测试")
    lines.append("python3 -m harness.benchmark               # 仅重跑对比基准")
    lines.append("```\n")
    lines.append("每个场景的网关原始日志在 `output/demo/<scenario>/gateway.log`，"
                 "客户端本地状态在 `output/demo/<scenario>/client-state/`，"
                 "位图/日志在 `output/demo/<scenario>/state/`。\n")
    return "\n".join(lines)


def main() -> int:
    DEMO_DIR.mkdir(parents=True, exist_ok=True)
    # Fresh demo evidence tree (benchmark artifacts live one level up and are
    # regenerated by run_benchmark).
    for child in list(DEMO_DIR.iterdir()):
        if child.is_dir():
            shutil.rmtree(child)
        else:
            child.unlink()

    rep = Reporter()
    rep.banner("网关演示：逐条确认(新) × 连续区间(旧) —— 断连后续传")
    rep.emit(f"工作区: {ROOT}")
    rep.emit(f"时间: {datetime.now().isoformat(timespec='seconds')}")
    rep.emit(f"Python: {sys.version.split()[0]}")

    rep.step("先运行位图 vs 连续位置基准（确定性 trace + 真实文件空间测量）")
    bench = run_benchmark(OUTPUT_DIR)
    for r in bench["space"]:
        rep.emit(f"    space N={r['n_commands']:>9,}: bitmap={r['bitmap_bytes']:>9} B, cursor={r['contiguous_bytes']} B")
    for r in bench["cost"]:
        rep.emit(
            f"    cost {r['trace']:<24} {r['backend']:<18} resend={r['resend_messages']:>4} "
            f"confirmed_resent={r['confirmed_resent']:>3} gap_skipped={r['gap_skipped']:>3}"
        )

    scenarios = [
        scenario_restart(rep),
        scenario_cross_version(rep),
        scenario_overlap(rep),
    ]

    results = {
        "generated_at": datetime.now().isoformat(timespec="seconds"),
        "python": sys.version.split()[0],
        "all_passed": rep.all_passed,
        "scenarios": scenarios,
        "checks": rep.checks,
        "benchmark_summary": {
            "space": bench["space"],
            "cost": bench["cost"],
            "artifacts": {"markdown": bench["markdown"], "csv": bench["csv"], "charts": bench["charts"]},
        },
    }
    (DEMO_DIR / "results.json").write_text(
        json.dumps(results, indent=2, ensure_ascii=False, default=str), encoding="utf-8"
    )
    report = render_report(results, bench)
    (DEMO_DIR / "report.md").write_text(report, encoding="utf-8")
    rep.write_transcript(DEMO_DIR / "transcript.txt")

    rep.banner("演示总结")
    for sc in scenarios:
        checks = [c for c in rep.checks if c["scenario"] == sc["id"]]
        passed = sum(1 for c in checks if c["ok"])
        rep.emit(f"  {sc['id']:<16} {passed}/{len(checks)} 断言通过  -> output/demo/{sc['id']}/")
    rep.emit(f"\n  报告: {DEMO_DIR / 'report.md'}")
    rep.emit(f"  结果: {DEMO_DIR / 'results.json'}")
    rep.emit(f"  对比: {OUTPUT_DIR / 'comparison.md'}")
    rep.emit(f"  总判定: {'ALL PASS ✅' if rep.all_passed else 'HAS FAILURES ❌'}")
    return 0 if rep.all_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
