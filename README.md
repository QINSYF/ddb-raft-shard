# ddb —— 基于 Raft 复制的分片 SQL 存储（方向一 × 方向二）

一个可在单机上一键跑通的**教学用分布式数据库原型**：用 Raft 复制组承载分片，
提供最小的 SQL 子集（CREATE / INSERT / UPDATE / DELETE / SELECT / JOIN / 聚合），
并内置可复现的故障注入、线性一致性检查与 8 项破坏/测量实验。

> 课程：分布式数据库开发 | 组队：2 人 | 随机种子固定 `20261026`

---

## 1. 一条命令跑通

```bash
python run.py --demo
```

不需要 Docker、不需要任何外部数据库、不需要联网。脚本会：

1. 起 **3 个数据分片组 × 3 副本 + 1 个目录组 × 3 副本**（共 12 个 Raft 节点）；
2. 建表（哈希分片 / 范围分片各一张）、写入 240 行、跑点查 / 聚合 / 跨分片 JOIN；
3. 杀一个分片的 Leader，验证选举耗时与"已确认写入不丢失"，重启后验证日志追平；
4. 采集并发读写历史并做线性一致性判定。

样例输出（节选）：

```
集群就绪，耗时 0.82 s
  g1: leader=n11  n11=Leader/term1  n12=Follower/term1  n13=Follower/term1
  ...
g1 当前 Leader = n11，执行 kill -9（Inbox 关闭、线程停止）
新 Leader = n13，选举耗时 0.394 s
崩溃前后点查结果条数：21 → 21，内容一致：True
追平结果：n11 指纹 (...) vs Leader (...) → 一致
```

> 实测参考（`evidence/E1_leader_crash/`，5 轮 × 200 写）：选举均值 399.8 ms / 最大 641.0 ms，
> 1000 条已确认写入崩溃后 100% 可读且零错值，重启副本 32–63 ms 追平。
> 数字随机器负载波动，以 `evidence/` 下的最新输出为准。

## 2. 其他入口

| 命令 | 作用 |
|---|---|
| `python run.py --demo` | 一键演示（默认入口） |
| `python run.py --shell` | 交互式 SQL 控制台，支持 `:crash n11` / `:partition a,b\|c,d` / `:heal` 等元命令 |
| `python run.py --serve` | 启动 HTTP 接口（`POST /sql`、`GET /status`、`POST /faults`），便于 curl 演示 |
| `python run.py --exp all` | 跑全部 8 项实验，输出写入 `evidence/` |
| `python run.py --exp E1` | 只跑某一项实验 |
| `python run.py --test` | 运行功能测试（等价于 `python tests/test_raft.py`） |
| `python run.py --figures` | 重新生成报告中的架构图、时序图与数据图 |

## 3. 环境与依赖

* **Python 3.10+**（开发与验证环境：CPython 3.12.14 / Windows 11）
* 运行期：**仅标准库**（`sqlite3`、`threading`、`http.server`…），无第三方依赖
* 生成报告图：`Pillow`（仅 `--figures` 需要，见 `requirements.txt`）
* 测试：既可用 `pytest`，也可直接 `python tests/test_raft.py`（无需安装 pytest）

```bash
pip install -r requirements.txt     # 仅 Pillow，用于重绘图
```

## 4. 目录结构

```
ddb-project/
├── run.py                  # 唯一入口
├── README.md
├── AI_USAGE.md             # AI 使用明细（课程要求）
├── requirements.txt
├── ddb/                    # 实现源码
│   ├── transport.py        # 模拟网络：丢包 / 延迟 / 分区 / 重排 / 时钟偏移
│   ├── storage.py          # SQLite 持久化（每节点一张日志表）
│   ├── raftlog.py          # 日志条目、提交规则（跨任期提交限制）、快照压缩
│   ├── raftnode.py         # Raft 节点：选举、复制、提交、ReadIndex / 租约读
│   ├── storage_node.py     # 一个副本 = RaftNode + 确定性状态机（含 OCC）
│   ├── shard.py            # 一致性哈希、范围分片、行编码、表结构
│   ├── catalog.py          # 目录组（表定义 + 分片归属），本身也是 Raft 复制组
│   ├── sqlparse.py         # 递归下降 SQL 解析器（最小子集）
│   ├── costmodel.py        # 以"传输行数"为度量的代价模型
│   ├── planner.py          # 分片裁剪、JOIN 策略选择
│   ├── executor.py         # 谓词下推、部分聚合、三种 JOIN
│   ├── cluster.py          # 集群装配 + SQL 入口 + 读写路径
│   ├── replicated_kv.py    # 线性一致 KV 客户端 + 历史记录器
│   ├── checker.py          # 线性一致性检查器（Wing & Gong 回溯）
│   ├── reshard.py          # 再分片（N 片 → M 片）与迁移比例统计
│   ├── experiments.py      # 8 项实验（E1–E8）
│   ├── experiment.py       # 实验框架：evidence 目录、meta、CSV/JSON 落盘
│   ├── http_api.py         # HTTP 接口
│   ├── figures.py          # 架构图 / 时序图绘制
│   └── figcharts.py        # 实验数据图绘制
├── tests/
│   └── test_raft.py        # 11 项功能测试
├── evidence/               # 按实验编号归档的原始证据（命令 / 输出 / 时间戳 / CSV）
│   ├── E1_leader_crash/
│   ├── E2_partition_3_2/
│   └── ...
└── figures/                # 报告用图（PNG 300 dpi）
```

## 5. 系统做了什么

| 能力 | 落点 |
|---|---|
| Leader 选举 + 随机化超时 | `raftnode.start_election()`，超时取 `[T, 2T)` |
| 日志复制 + nextIndex / matchIndex 回退 | `raftnode.on_append_entries() / on_append_reply()` |
| **跨任期提交限制**（只提交当前任期条目） | `raftlog.advance_commit()` 里的 `term != current_term: break` |
| 线性一致读 | `raftnode.read_index()`：占多数的空心跳 + 等待 apply 追上 |
| 租约读 | `raftnode.check_lease()`：需每轮心跳被多数派确认 |
| 持久化与重启恢复 | `storage.py` + `raftnode.restart()` |
| 分片（哈希 / 范围，N 可配） | `shard.py`（一致性哈希 VNODES=256） |
| 路由表 / 目录 | `catalog.py`，存放在 `c1` 复制组 |
| 跨分片 JOIN：本地化 / 广播 / 重分区 | `executor.py` + `planner.py` |
| 谓词下推 + 部分聚合（SUM/COUNT/MIN/MAX/AVG） | `executor.py` |
| 以传输行数为度量的代价模型 | `costmodel.py` |
| 再分片与迁移比例 | `reshard.py` |
| 线性一致性检查器 | `checker.py` |

### 为什么选 CP
分区发生时，少数派一侧的写请求**直接返回 `Unavailable`**，不做本地先写后合并。
这条策略落在两处代码：`cluster.leader_of()`（只返回"非孤立"的 Leader）与
`raftnode.read_index()`（多数派确认失败即拒绝读）。
`transport.reachable()` 把"对端崩溃"与"对端被分区隔断"统一考虑，避免被隔离的
旧 Leader 误以为还能凑出多数派。

## 6. 测试

```bash
python tests/test_raft.py        # 或 python -m pytest tests/ -q
```

覆盖：单 Leader 选举、超时随机化、同任期不重复投票、日志复制与追平、
持久化（重启后任期/投票/日志恢复）、跨任期提交规则、线性一致读写、
少数派拒绝读、**Leader 崩溃后已确认写入不丢失**、检查器对已知正例/反例的判定、
真实并发历史判定。

## 7. 实验（证据在 `evidence/`）

| 编号 | 名称 | 目录 |
|---|---|---|
| E1 | Leader 崩溃：选举耗时与持久性 | `E1_leader_crash/` |
| E2 | 网络分区 3-2：多数派可写 / 少数派拒写 / 恢复收敛 | `E2_partition_3_2/` |
| E3 | 跨任期提交：旧任期条目不得仅凭副本计数提交 | `E3_cross_term_commit/` |
| E4 | 租约读与时钟偏移；线性一致性判定 | `E4_lease_read_skew/` |
| E5 | 20% 丢包下的复制与恢复 | `E5_packet_loss/` |
| E6 | 与 SQLite 基线对拍 | `E6_sql_parity/` |
| E7 | 再分片 N=3→4 的迁移比例 | `E7_reshard_3_to_4/` |
| E8 | 广播 / 重分区策略翻转临界点 | `E8_strategy_flip/` |

每个目录包含 `command.txt`（复现命令）、`meta.txt`（时间、机器、种子、注入参数）、
`output.log`（原始输出）、`result.json`（结构化结果）以及该实验的 CSV 数据。

**最近一次完整运行：8/8 通过，总用时 237 s。** 关键结果：

| 编号 | 判定 | 关键数字 |
|---|---|---|
| E1 | PASS | 5 轮×200 写：选举均值 399.8 ms / 最大 641.0 ms（判据 3 s）；1000 条已确认写入崩溃后 100% 可读、错值 0 |
| E2 | PASS | 相位 A 多数派侧 20/20 成功；相位 B 少数派侧旧 Leader 0/20 成功、读被拒，同时多数派侧仍可写 10/10；恢复后 5 副本指纹一致 |
| E3 | PASS | 白盒 3/3 符合规则；"只看副本计数"的错误实现对照确实错误提交；真实集群以 term-2 NOOP 为链提交旧条目 |
| E4 | PASS | 基线历史可线性化；+300 ms 时钟偏移组旧读 0（`lease_confirmed` 保护生效，已如实记录） |
| E5 | PASS | 20% 丢包下已确认写 150 条丢失 0；单 Leader；任期稳定为 1；nextIndex 回退 0 |
| E6 | PASS | **39/39 条查询与 SQLite 一致**；非目标语句 4/4 按设计拒绝；NULL 排序差异 1 条单独标注 |
| E7 | PASS | 迁移 682/3000 = 22.73%（理论 25%，偏差 2.27 pp）；迁移后行数 3000、校验和逐字节相同 |
| E8 | PASS | 理论 m\*=300，实测翻转区间 (300, 350]，偏离 8.3%；每点实测传输行数与代价模型吻合 |

## 8. 已知边界（详见报告 2.6 与 4.5）

1. **协调者是单点**：`Cluster` 对象本身不是复制组，崩溃即整集群不可用（无状态，重启可恢复）。
2. **语句级原子性缺失**：一条 INSERT 的多行按分片聚合成多个 Raft 提案，不保证跨片"全有或全无"。
3. **租约读依赖有界时钟漂移**：租约长度 120 ms，若机器时钟漂移超出该界，租约读可能返回旧值
   （E4 专门验证这一边界）。
4. **不支持跨行事务 / 两阶段提交**：`UPDATE ... WHERE` 只对单行做乐观并发控制。
5. **检查器只覆盖寄存器模型**：单键读写，不覆盖多键事务的不变式。
6. **JOIN 仅支持两表等值连接**，不支持 OR 谓词与嵌套子查询。

## 9. 复现性

* 随机种子固定为 `20261026`（`ddb/experiment.py::SEED`），选举超时、网络延迟、数据生成都用它。
* 网络延迟在发送时刻采样：`delay = base + U(0, jitter)`，默认 base=1 ms、jitter=2 ms。
* 每项实验开始时删除旧的 `data/exp/<id>` 目录，保证从干净状态开始。
* Windows 下 SQLite 句柄在 `Cluster.stop()` 中显式关闭，避免文件锁导致后续实验失败。