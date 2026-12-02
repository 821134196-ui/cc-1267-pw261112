# 网关演示报告：新版逐条确认 × 旧版连续区间

生成时间：2026-12-02T12:10:03  
Python：3.11.2  
总体结果：**全部断言通过 ✅**

## 架构：三个分离的层

```
命令源/控制面 --emit--> CommandLog (commands.log, 每条 fsync)
                              |
                    GatewayServer (TCP + 控制端口)
        +---------------------+----------------------+
   v1 旧客户端                 v2 新客户端
   ack_range upto=N           ack seqs=[...]
        |                           |
        v                           v
   AckStage（连接内内存暂存，ack_staged）  <-- 随连接/进程消失
        | flush（阈值/定时/控制面/EOF/SIGTERM）
        v
   BitmapAckStore（ack.journal append+fsync + bitmaps/*.bin 快照）
   或 ContiguousAckStore（仅一个 upto 游标文件，作为对比基线）
        |
   重连 hello(client_id, protocol)
   v2 -> exact_pending(bitmap)；v1 -> contiguous suffix(frontier)
```

## 场景结果

### restart — 进程重启 + 暂存/持久分离 ✅ 通过

| # | 断言 | 结果 | 证据 |
|---:|---|---|---|
| 1 | 12 条命令全部投递到在线客户端 | PASS |  |
| 2 | P 批次落盘：newly 恰为 P，无重叠 | PASS | newly=[1, 2, 3, 4, 5, 7, 9] |
| 3 | S 批次停留在连接内 AckStage（未持久化） | PASS | mid=c-restart-m2 |
| 4 | 崩溃重启后重放集合 = 1..12 \ 已持久化P = {6,8,10,11,12} | PASS | 实际=[6, 8, 10, 11, 12] |
| 5 | 已持久化的 P={1..5,7,9} 一条都没有重发（不反复重发已确认） | PASS |  |
| 6 | 客户端本地去重把重放的 5 条全部识别为重复投递（at-least-once 幂等） | PASS | dup 标记={6: True, 8: True, 10: True, 11: True, 12: True} |
| 7 | 重放 ack 全部 newly 落盘 | PASS |  |
| 8 | 持久确认计数 = 12 | PASS | confirmed_count=12 |
| 9 | 全部确认后重连 replay_seqs=[] | PASS | replay=[] |
| 10 | {13,14,15} 处于暂存未持久化 | PASS |  |
| 11 | 优雅停止已把暂存的 {13,14,15} 落盘：重启后只重放真正未确认的 {16,17,18} | PASS | 实际=[16, 17, 18] |
| 12 | 1..18 全部持久确认后重连 replay_seqs=[] | PASS |  |
| 13 | 最终位图快照：18 条命令仅占 ceil(18/8)=3 字节（1 bit/命令） | PASS | files=['c-ce662dd6c75f05e1.bin'] bytes=3 |

<details><summary>关键证据数据</summary>

```json
{
  "emitted_initial": [
    1,
    2,
    3,
    4,
    5,
    6,
    7,
    8,
    9,
    10,
    11,
    12
  ],
  "replay_after_sigkill": [
    6,
    8,
    10,
    11,
    12
  ],
  "confirmed_after_recovery": 12,
  "emitted_second": [
    13,
    14,
    15,
    16,
    17,
    18
  ],
  "replay_after_sigterm": [
    16,
    17,
    18
  ],
  "bitmap_snapshot_bytes": 3
}
```

</details>

### cross-version — 跨版本重连 ✅ 通过

| # | 断言 | 结果 | 证据 |
|---:|---|---|---|
| 1 | 首个 hello 协商为 protocol=v1 | PASS |  |
| 2 | v1 区间 ack [1..3] 转成位图前缀 | PASS |  |
| 3 | v1→v2 升级重连：网关按位图精确重放未确认的 {4,5,6,7,8}（区间确认被尊重） | PASS | protocol=v2 replay=[4, 5, 6, 7, 8] |
| 4 | v2 逐条 ack 精确落盘（newly 与发送集合一致） | PASS |  |
| 5 | 带缺口重连：replay={6,8,11,12}，不跳缺口、不重发已确认 | PASS | replay=[6, 8, 11, 12] |
| 6 | v1 回退重连拿到连续后缀 [6..12]：所有真实缺口 {6,8,11,12} 均被覆盖（不跳缺口） | PASS | replay=[6, 7, 8, 9, 10, 11, 12] |
| 7 | 量化旧协议兼容税：位图中已逐条确认的孤岛 {7,9,10} 被连续后缀保守重送（客户端去重兜底） | PASS | overlap_resent=[7, 9, 10] |
| 8 | 重叠区间合并：newly={6,8,11,12}，overlap=此前已确认的 8 条 | PASS | newly=[6, 8, 11, 12] overlap=[1, 2, 3, 4, 5, 7, 9, 10] |
| 9 | 区间合并后 v2 重连 replay_seqs=[]（两种协议看到同一持久状态） | PASS | replay=[] |
| 10 | 共享持久确认计数 = 12 | PASS |  |

<details><summary>关键证据数据</summary>

```json
{
  "v2_reconnect_gaps": [
    6,
    8,
    11,
    12
  ],
  "v1_fallback_replay": [
    6,
    7,
    8,
    9,
    10,
    11,
    12
  ],
  "v1_fallback_overlap_resent": [
    7,
    9,
    10
  ],
  "final_confirmed": 12
}
```

</details>

### overlap — 确认范围重叠 ✅ 通过

| # | 断言 | 结果 | 证据 |
|---:|---|---|---|
| 1 | A：newly=[1,2,3] | PASS |  |
| 2 | B：区间重叠 {1,2,3} 计入 overlap，仅新增 {4,5} | PASS | newly=[4, 5] overlap=[1, 2, 3] |
| 3 | C：重复 ack 不改变状态，全部计为 overlap | PASS |  |
| 4 | D：新增 {6,7}，overlap=[1..5] | PASS |  |
| 5 | E：newly=[9] | PASS |  |
| 6 | 持久状态 = 连续前缀 1..7 + 孤岛 9（confirmed=8, frontier=7） | PASS | state={'backend': 'bitmap', 'confirmed_count': 8, 'contiguous_frontier': 7, 'bitmap_bytes': 2, 'bitmap_bits_per_command': 1.0} |
| 7 | 重放集合恰为 {8,10} | PASS | replay=[8, 10] |
| 8 | 缺口确认 newly=[8,10] | PASS |  |
| 9 | 重试的重叠区间全部命中 overlap=[1..7]，无新增、无报错 | PASS |  |
| 10 | 最终重连 replay_seqs=[] | PASS | replay=[] |

<details><summary>关键证据数据</summary>

```json
{
  "state_before_reconnect": {
    "backend": "bitmap",
    "confirmed_count": 8,
    "contiguous_frontier": 7,
    "bitmap_bytes": 2,
    "bitmap_bits_per_command": 1.0
  },
  "replay_gaps": [
    8,
    10
  ]
}
```

</details>

## 位图 vs 只保存连续位置：对比摘要

完整表格与图表：[`../comparison.md`](../comparison.md)、[`../comparison.csv`](../comparison.csv)、[`../comparison-space.svg`](../comparison-space.svg)、[`../comparison-resend.svg`](../comparison-resend.svg)。

### 空间（真实落盘字节）

| N | 位图字节 | 连续游标字节 | 倍数 |
|---:|---:|---:|---:|
| 1,000 | 125 | 70 | 1.8× |
| 10,000 | 1,250 | 72 | 17.4× |
| 100,000 | 12,500 | 74 | 168.9× |
| 1,000,000 | 125,000 | 75 | 1666.7× |

### 重送成本（按 trace 汇总；bitmap 列即本网关策略）

| Trace | 策略 | 重送 | 已确认被重送 | 跳过缺口 |
|---|---|---:|---:|---:|
| old-v1-contiguous | 位图(精确) | 10 | 0 | 0 |
| old-v1-contiguous | 连续位置(最优前缀) | 10 | 0 | 0 |
| old-v1-contiguous | 连续位置(仅区间) | 10 | 0 | 0 |
| old-v1-contiguous | max游标(不安全) | 10 | 0 | 0 |
| new-v2-pointwise-gaps | 位图(精确) | 125 | 0 | 0 |
| new-v2-pointwise-gaps | 连续位置(最优前缀) | 344 | 219 | 0 |
| new-v2-pointwise-gaps | 连续位置(仅区间) | 350 | 225 | 0 |
| new-v2-pointwise-gaps | max游标(不安全) | 1 | 0 | 124 |
| mixed-cross-version | 位图(精确) | 9 | 0 | 0 |
| mixed-cross-version | 连续位置(最优前缀) | 12 | 3 | 0 |
| mixed-cross-version | 连续位置(仅区间) | 14 | 5 | 0 |
| mixed-cross-version | max游标(不安全) | 7 | 0 | 2 |
| overlap-ranges | 位图(精确) | 2 | 0 | 0 |
| overlap-ranges | 连续位置(最优前缀) | 3 | 1 | 0 |
| overlap-ranges | 连续位置(仅区间) | 6 | 4 | 0 |
| overlap-ranges | max游标(不安全) | 1 | 0 | 1 |

![空间对比](../comparison-space.svg)

![重送对比](../comparison-resend.svg)

## 复现方式

```bash
bash run_demo.sh          # 运行全部三个场景 + 基准，生成 output/ 下全部产物
python3 -m unittest discover -s tests -v   # 单元/集成测试
python3 -m harness.benchmark               # 仅重跑对比基准
```

每个场景的网关原始日志在 `output/demo/<scenario>/gateway.log`，客户端本地状态在 `output/demo/<scenario>/client-state/`，位图/日志在 `output/demo/<scenario>/state/`。
