# sre-alert-source-freshness-validator

多来源指标采集的新鲜度、服务状态与 episode 判定系统。仅依赖 Python 3
标准库；确定性仿真和真实多进程 UDP 采集共用同一个 `ValidationEngine`。

## 解决的问题

1. 采集器停报后，最后一份样本不能继续证明健康：车道超过新鲜度窗口后，
   实体只能进入 `stale`（采集失效/证据未知），任何过期车道都不会参与
   `healthy` 或 `fault` 判定。
2. 恢复过程中的短暂断流不能制造假故障：断流时间短于新鲜度窗口时，状态
   不翻转、不写新 episode；新鲜的零流量心跳单独判定为 `idle`。
3. 跨区域切换时，复制、重放、乱序的旧样本不能覆盖新数据：每个
   `(entity, origin)` 维护 `(epoch, seq)` 水位线，旧 epoch 或旧序列在写入
   车道状态前即被拒绝。切换收敛以新区域出现在状态页 `fresh_origins` 为准。
4. 状态页、告警流和错误预算共享同一个引擎与 episode 时间线。每次状态翻转
   只产生一条 `StatusEvent` / `alerts.jsonl` 记录；错误预算从闭合 FAULT
   episode 的累计时长和当前开放 FAULT episode 计算。

## 状态机

| 状态 | 含义 | 证据要求 |
| --- | --- | --- |
| `healthy` | 服务正常处理流量 | 至少一条新鲜样本，`traffic > 0` 且错误率低于阈值 |
| `idle` | 服务存活但无流量 | 所有新鲜车道均为零流量心跳 |
| `fault` | 真实服务故障 | 任一新鲜车道报告 `error_rate >= 0.5` 且 `traffic > 0` |
| `stale` | 采集失效/证据未知 | 没有任何新鲜车道；明确不得视为健康 |

新鲜度只按样本到达 worker 的单调时钟时间计算，不采信采集器自带时间戳；
停摆采集器的时钟和旧样本时间戳都不是可信健康证据。

## 有界资源

- 每个实体的车道数有上限（默认 8），UDP 解码拒绝空实体、负序号和越界指标。
- 长期无证据的实体在 `idle_entity_ttl` 后从实时状态中驱逐。
- 实时实体数有硬上限（默认 4096），按 LRU 回收最久未活动实体。
- 闭合 episode 使用全局环形缓冲（默认 8192 条）；FAULT 累计时长使用有界
  LRU 字典保存，因此旧 episode 被淘汰不会改变错误预算总量。
- 采集进程和 worker 都是短周期、无大对象累积的事件循环；验收器后台采样
  worker RSS、实体数和车道数。

## 目录

- `alertvalidator/model.py`：样本、车道、实体状态、episode 和事件模型。
- `alertvalidator/config.py`：新鲜度、阈值、扫描周期和资源上限。
- `alertvalidator/engine.py`：水位线写入、到达时间新鲜度、状态聚合、LRU/TTL
  驱逐和错误预算。
- `alertvalidator/episodes.py`：单一状态翻转事件、episode 生命周期和有界历史。
- `alertvalidator/transport.py`：带 magic 的 JSON/UDP 编解码与输入校验。
- `alertvalidator/source.py`：真实多进程采集器，控制文件注入停采、分区、
  故障和零流量。
- `alertvalidator/worker.py`：UDP ingest、周期 sweep、原子状态页和告警 JSONL。
- `alertvalidator/simulator.py`：虚拟时钟确定性 chaos 仿真。
- `alertvalidator/acceptance/`：SLO 评分、确定性场景和真实多进程验收。
- `tests/`：21 个单元、时间线、有界性、传输和场景 SLO 测试。

## 运行

```bash
# 全部单元/回归测试
python3 -m unittest discover -s tests

# 7 个确定性场景 + 真实多进程验收
python3 run_acceptance.py --json artifacts/acceptance-report.json

# 只跑虚拟时间仿真（毫秒级，无真实睡眠）
python3 run_acceptance.py --sim-only

# 只跑真实多进程数据源、UDP、控制文件分区/恢复和切换
python3 run_acceptance.py --mp-only
```

多进程验收会真实拉起 1 个 worker 和 3 个 collector：

- 三来源基线全部进入 `fresh_origins` 后才开始评分，避免进程启动竞态。
- 依次注入单采集器停止、全部采集器停止、短分区恢复、真实高错误率故障、
  故障恢复、零流量和跨区域切换。
- 切换后等待新区域 `region-c` 成为新鲜来源，再发送旧 `region-a` 的重放
  数据，验证水位线拒绝和状态不被覆盖。
- 评分独立读取原子写入的 `status.json` 与 `alerts.jsonl`，核对硬不变量、
  episode 比例、检测/收敛时延和资源峰值。

## SLO 对应

| 验收要求 | 实现/评分保障 |
| --- | --- |
| 过期证据视为健康为 0 | 新鲜窗口外车道不参与判定；评分对 `expected=stale, observed=healthy` 直接计数 |
| 关键故障漏报为 0 | 任一新鲜高错误率车道即 `fault`；场景在故障结束时核对检测记录 |
| 错误 episode 比例 < 0.5% | 短断流不翻转；事件/episode 时间线由同一 tracker 派生并与 ground truth 比较 |
| 失效发现 <= 15s | 默认 5s 新鲜窗口 + 0.25–0.5s sweep/页面发布；评分同时统计故障和 STALE 发现时延 |
| 区域切换收敛 <= 30s | `(epoch, seq)` 拒绝旧样本；验收以新区域进入 `fresh_origins` 计时 |
| CPU/内存有界 | 车道/实体/episode/预算字典均有上限，TTL + LRU 回收，高基数场景和 tracemalloc 测试 |

在当前容器中的本机连续验证结果见 `artifacts/acceptance-report.json`；
真实多进程场景通常为 `mismatch_ratio=0`、`wrong_episode_ratio=0`、
`stale_as_healthy=0`、`missed_faults=0`，故障/STALE/切换时延均远低于限额。
