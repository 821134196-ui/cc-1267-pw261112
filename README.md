# Pointwise-Delivery Gateway

让**新版客户端（逐条确认，v2）**和**旧版客户端（只确认连续区间，v1）**在断连后都能
从断点继续接收命令的网关。核心保证：

> 中断前存在确认缺口时，网关 **既不跳过任何缺口**（未确认的序列一定会重放），
> 也 **不重发已经持久确认的命令**（位图精确重放）。

实现仅依赖 Python 3.11 标准库；端到端演示通过**真实子进程 + TCP** 完成
（`SIGKILL` 进程重启、跨协议重连、重叠确认），并附带位图 vs 连续位置的
空间/重送成本基准与图表。

---

## 1. 三个被刻意分开的能力

| 层 | 模块 | 生命周期 / 持久性 | 职责 |
|---|---|---|---|
| 服务端持久确认 | [`gateway/ackstore.py`](gateway/ackstore.py) | 磁盘：`ack.journal`（append + fsync）+ `bitmaps/*.bin` 快照；重启后重放 journal 重建 | 按 `client_id` 保存权威确认状态。位图后端精确记录每个 seq；区间 ack 等价于置位前缀 |
| 连接内暂存确认 | [`gateway/stage.py`](gateway/stage.py) | 仅内存，属于一个 `Session`；`ack_staged` 之后、`ack_flushed` 之前 | 合并/缓冲 ack，按阈值/定时/控制面/连接 EOF/网关 SIGTERM 批量刷入持久层。**网关被 `kill -9` 时这层丢失** |
| 客户端重连能力 | [`gateway/client.py`](gateway/client.py) | 客户端本地 `client-state/<id>.json`（已处理集合 + 连接次数）；自动重连循环 + 带 `client_id/protocol` 的 resume hello | 断线自动重连、按 seq 幂等去重、分别发送 point/range 两种 ack、等待 `ack_staged/ack_flushed` 确认 |

另外两层支撑设施：[`gateway/commandlog.py`](gateway/commandlog.py) 是每条命令
append+fsync 的持久序列日志（网关重启后可重放历史命令）；[`gateway/server.py`](gateway/server.py)
是 TCP 网关 + 控制面。

## 2. 协议（JSON Lines over TCP）

客户端 → 网关：

```jsonc
{"type":"hello","client_id":"alice","protocol":"v2"}      // 重连也用同一 client_id
{"type":"ack","mid":"m1","seqs":[7,9]}                   // v2 逐条（也接受 "seq":7）
{"type":"ack_range","mid":"m2","upto":5}                 // v1 连续区间：1..5 全部收到
{"type":"ping"}
```

网关 → 客户端：

```jsonc
{"type":"welcome","protocol":"v2","high_water":18,"replay_count":5,"replay_seqs":[6,8,10,11,12]}
{"type":"command","seq":6,"payload":{...}}
{"type":"replay_end","count":5}
{"type":"ack_staged","mid":"m1","entry_id":"e1","durable":false}
{"type":"ack_flushed","mid":"m1","ok":true,"durable":true,
 "result":{"kind":"point","newly":[7,9],"overlap":[]}}   // journal+fsync 完成后才发
```

**重放策略按 hello 协议塑形**（[`gateway/server.py`](gateway/server.py) `_handle_hello`）：

- `protocol=v2`：`replay = 1..H \ 已确认位图`，升序——缺口与未持久化的暂存 ack
  都会重放，已确认位绝不重放。
- `protocol=v1`：`C = 最长连续已确认前缀`，`replay = C+1..H` 的连续后缀——
  旧客户端只能消费连续流；若同一 `client_id` 此前用 v2 留下了前缀之外的确认孤岛，
  这些孤岛会被保守重送（协议兼容税，基准中量化），但所有真实缺口仍被覆盖。

ack 入口对两种报文形式一视同仁（区间即批量置位），因此重叠区间、重复 ack、
重连后的 ack 重试都按位图 OR 合并，`newly/overlap` 明确区分。

## 3. 运行

```bash
cd /workspace
bash run_demo.sh                 # 一键：基准 + 三个端到端场景 + 报告（约 1 分钟）
# 等价入口：python3 demo.py

python3 -m unittest discover -s tests -v   # 13 个单元/集成测试（含进程内真实 TCP 重连）
python3 benchmark.py             # 只跑位图 vs 连续位置基准，刷新 output/comparison.*
```

产物：

- `output/demo/report.md` — 三场景 33 条断言的完整报告（含证据表）
- `output/demo/results.json` — 结构化结果
- `output/demo/transcript.txt` — 完整运行日志
- `output/demo/<scenario>/gateway.log` — 每个场景真实网关进程日志
- `output/demo/<scenario>/state/` — `commands.log`、`ack.journal`、位图快照、客户端状态
- `output/comparison.md` / `comparison.csv` / `comparison-space.svg` / `comparison-resend.svg`

## 4. 三个演示场景（本次实跑结果：33/33 断言通过）

### 场景 1 — 进程重启 + 暂存/持久分离（`output/demo/restart/`）

1. 注入命令 1..12；v2 客户端逐条 ack 持久集合 **P={1,2,3,4,5,7,9}**
   （等 `ack_flushed`，确认 journal 落盘）。
2. 再发 **S={8,11}** 但只等 `ack_staged`（30s 定时 flush、10 万阈值，演示期不自动刷）。
3. `SIGKILL -9` 强杀网关 → 用同一 state 目录重启。
   - 重放集合恰为 **`[6,8,10,11,12]`** = `1..12 \ P`：
     已持久化的 P 一条未重发；仅在内存暂存的 {8,11} 随崩溃丢失、被重放
     （客户端本地状态把它们标为 `duplicate=True`，幂等去重后重新 ack）。
4. 收敛到 1..12 全确认后主动重连 → `replay_seqs=[]`。
5. 再注入 13..18，对 {13,14,15} 只做暂存；对网关发 **SIGTERM**
   （关闭流程 flush 全部 stage + 快照位图）；重启后重放恰为 **`[16,17,18]`**——
   干净关闭保住了暂存 ack。
6. 最终位图快照 `c-*.bin` 对 18 条命令仅 **3 字节 = ceil(18/8)**。

### 场景 2 — 跨版本重连（`output/demo/cross-version/`）

同一 `client_id=cv-client`：

1. 先以 **v1** 连接，收到 1..8 后发 `ack_range upto=3` → 位图前缀 {1,2,3}。
2. 切换 **v2** 重连（模拟升级）→ 精确重放 **`[4,5,6,7,8]`**（区间确认被共享状态尊重）。
3. 注入 9..12；v2 逐条 ack `{4,5,7,9,10}`，形成缺口 {6,8,11,12} 与孤岛 {7,9,10}；
   v2 再重连 → 精确重放 **`[6,8,11,12]`**。
4. 回退 **v1** 重连（旧二进制/回滚）→ 网关按最长连续前缀 C=5 给连续后缀
   **`[6..12]`**：真实缺口全部覆盖（不跳缺口），但已逐条确认的孤岛
   **{7,9,10} 被保守重送 3 条**——这正是旧线协议的兼容成本，客户端去重兜底。
5. 旧客户端发重叠区间 `ack_range upto=12` → 合并结果
   `newly=[6,8,11,12]`、`overlap=[1,2,3,4,5,7,9,10]`（8 条重叠）；
   再切回 v2 → `replay_seqs=[]`，证明两种协议看到的是同一份持久真值。

### 场景 3 — 确认范围重叠（`output/demo/overlap/`）

对同一客户端依次发送：point `[1,2,3]` → range `upto=5`（重叠 3 条）→
重复 point `[2,4]`（全部 overlap）→ range `upto=7`（新增 6,7）→
point `[9]`（孤岛）。此时持久状态 = 前缀 1..7 + 孤岛 9（confirmed=8, frontier=7）。
重连 → 精确重放 **`[8,10]`**；确认后重发旧区间 `upto=7`（重连后的 ack 重试）→
`newly=[]`、`overlap=[1..7]`；再次重连 → 空。

## 5. 位图 vs 只保存连续位置（基准实算）

基准代码：[`harness/benchmark.py`](harness/benchmark.py)；trace 与成本模型：
[`gateway/cost.py`](gateway/cost.py)、[`gateway/planner.py`](gateway/planner.py)。
重送流量按每条 256 字节载荷折算。

### 空间（真实落盘文件）

| N 命令 | 位图状态 | 连续游标文件 | 倍数 |
|---:|---:|---:|---:|
| 1,000 | 125 B（=ceil(N/8)） | 71 B | 1.8× |
| 10,000 | 1,250 B | 73 B | 17.1× |
| 100,000 | 12,500 B | 73 B | 171× |
| 1,000,000 | 125,000 B（≈122 KiB，1 bit/命令） | 75 B（裸整数仅 8 B） | 1,667× |

位图另有 append-only journal（崩溃 redo），可定期 snapshot 后截断；基准中
一次性大批次 journal 为上限值，演示按小批次 fsync。

### 重送成本（四个重连边界汇总，节选）

| Trace | 策略 | 重送命令 | 已确认被重送 | 跳过缺口 |
|---|---|---:|---:|---:|
| old-v1-contiguous | 位图 / 连续位置（任意变体） | 10 | 0 | 0 |
| new-v2-pointwise-gaps（200 条、72% 随机逐条确认） | **位图（本网关）** | **125** | **0** | **0** |
| | 连续位置·最优前缀 | 344 | 219 | 0 |
| | 连续位置·仅区间游标 | 350 | 225 | 0 |
| | `max(ack)` 不安全游标 | 1 | 0 | **124** |
| mixed-cross-version（场景 2 同构数字） | **位图** | **9** | **0** | **0** |
| | 连续位置·最优前缀 | 12 | 3（{7,9,10}） | 0 |
| | 连续位置·仅区间游标 | 14 | 5 | 0 |
| | `max(ack)` 不安全游标 | 7 | 0 | 2（{6,8}） |
| overlap-ranges（场景 3 同构数字） | **位图** | **2** | **0** | **0** |
| | 连续位置·最优前缀 | 3 | 1（{9}） | 0 |
| | `max(ack)` 不安全游标 | 1 | 0 | 1（{8}） |

结论：

- **纯旧版连续确认**时两种表示等价（位图只多花 N/8 字节）。
- **一旦出现逐条确认的缺口/孤岛或跨版本重叠**，位图是唯一同时满足两条硬约束的
  表示：重送数等于真实未确认数，`confirmed_resent=0` 且 `gap_skipped=0`。
- 只存连续位置要么把前缀之后的已确认孤岛全部重送（冗余流量，跨版本时可被实测量化），
  要么用 `max(seq)` 式游标**越过缺口**——直接违反需求。
- 空间代价在网关场景可忽略（每客户端每百万命令 122 KiB），用极小的固定空间
  换精确恢复，是正确权衡。

## 6. 手动试玩

```bash
cd /workspace
python3 -m gateway.server --state-dir /tmp/gw-state \
  --host 127.0.0.1 --port 18080 --control-port 18081 \
  --ack-backend bitmap --flush-interval 30
```

另开终端：

```bash
cd /workspace && PYTHONPATH=/workspace python3 - <<'PY'
from gateway.client import ReconnectingClient
from harness.gateway_proc import ControlClient

c = ReconnectingClient("manual", "v2", lambda: ("127.0.0.1", 18080),
                       state_path="/tmp/manual-client.json").start()
c.wait_welcomes(1)
ctrl = ControlClient(18081)
print("emit:", ctrl.emit(5)["seqs"])
c.wait_received(list(range(1, 6)))
m = c.ack_points([1, 2, 4])          # 制造缺口 3,5
c.wait_staged(m); ctrl.flush_acks(); c.wait_flushed(m)
c.drop()                              # 模拟断线，客户端自动重连
w = c.wait_welcomes(2)
print("replay seqs:", w["replay_seqs"])   # [3, 5]
c.close()
PY
```

网关也支持 `--ack-backend contiguous`（连续游标基线模式；收到 v2 逐条 ack 会
返回 `ignored` 并按游标后缀重放），用于现场对比两种后端行为。

## 7. 正确性与取舍说明

- **顺序**：hello 重放与命令 fan-out 在同一把 `stream_lock` 下完成
  （[`server.py`](gateway/server.py) `_handle_hello` / `emit`）：先在锁内计算
  重放集合、把 session 注册进 registry、入队重放消息，之后的新命令才会 fan-out，
  每连接单 writer 线程保序。
- **持久性边界**：命令先 fsync 再 fan-out；ack 先入内存 stage（`ack_staged`），
  `commit` 完成 journal fsync 后才回 `ack_flushed`。客户端只把 `ack_flushed`
  视为已持久化；崩溃丢失未 flush 的 stage 是设计内的 at-least-once 语义，
  客户端用本地 processed 集合幂等去重。
- **崩溃恢复**：`CommandLog` 启动时校验序号连续；`BitmapAckStore` 重放 journal
  重建位图；快照用于压缩/快速加载（当前 journal 体量即演示规模）。
- **范围扩展**：位图按流高水位增长（稀疏高序号也只占 `ceil(H/8)`）；生产化可加
  快照 + journal 截断、按客户端分片、保留窗口/TTL、把 `CommandLog` 换成
  Kafka/MySQL 等外部持久源——三个层的接口（`AckStore`/`AckStage`/`ReconnectingClient`）
  已按此边界隔离，替换不影响协议与重放语义。
