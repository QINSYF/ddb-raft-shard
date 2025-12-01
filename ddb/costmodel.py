"""以"传输行数"为度量的代价模型。

为什么用行数而不是毫秒？
    本作业在单机上用线程模拟多节点，耗时被 GIL、调度抖动与日志写盘主导，不可稳定复现；
    "跨节点搬动了多少行"完全由策略决定，与机器无关，可复现、可对拍。
    报告 4.4 节同时给出实测耗时作为辅助证据（耗时由同一脚本、同一种子采集）。

三种跨分片 JOIN 策略：
    A 本地化（shard-local）   两表按**同一连接键**、同一策略、同分片数共置 -> 0 行跨片
    B 广播（broadcast）       把小表整体复制到另一侧每个分片        -> m·N 行
    C 重分区（repartition）   两侧按连接键重新分桶                  -> k·(M+m) 行

    其中 M/m 为两表行数，N 为大表分片数，k = REPARTITION_OVERHEAD 为每行的调度开销倍数
    （一份数据要经过"分桶写出、目的端写入、调度元信息"三次搬运，取 k=3）。

临界点（B = C）：  m·N = k·(M + m)  =>  m* = k·M / (N − k)
    E8 实验固定 M、N，改变小表行数 m 找翻转点，与 m* 对照。
"""

from __future__ import annotations

from dataclasses import dataclass, field

REPARTITION_OVERHEAD = 3.0

# 策略标识
LOCAL = "A_shard_local"
BROADCAST = "B_broadcast"
REPARTITION = "C_repartition"


@dataclass
class TableStats:
    """一张表在各分片上的行数（倾斜实验就是看它的分布）。"""

    table: str
    per_shard: list[int]

    @property
    def total(self) -> int:
        return sum(self.per_shard)

    @property
    def num_shards(self) -> int:
        return len(self.per_shard)

    @property
    def max_shard(self) -> int:
        return max(self.per_shard) if self.per_shard else 0

    @property
    def mean(self) -> float:
        return self.total / self.num_shards if self.num_shards else 0.0

    @property
    def max_over_mean(self) -> float:
        m = self.mean
        return (self.max_shard / m) if m else 0.0

    def describe(self) -> dict:
        return {"table": self.table, "per_shard": list(self.per_shard),
                "total": self.total, "max_over_mean": round(self.max_over_mean, 3)}


@dataclass
class Plan:
    """一次查询的物理计划（explain 输出的就是它）。"""

    kind: str                       # scan / local_join / broadcast_join / repartition_join / update / delete
    shards: list[int]
    est_rows: int = 0               # 估计传输行数
    detail: dict = field(default_factory=dict)
    alternatives: list[dict] = field(default_factory=list)

    def as_dict(self) -> dict:
        return {"kind": self.kind, "shards": list(self.shards), "est_rows": self.est_rows,
                **self.detail, "alternatives": self.alternatives}


class CostModel:
    def __init__(self, k: float = REPARTITION_OVERHEAD):
        self.k = k

    def join_costs(self, left: TableStats, right: TableStats, *, co_located: bool) -> dict:
        if co_located:
            return {LOCAL: 0, BROADCAST: 0, REPARTITION: 0}
        b = min(left.total, right.total) * max(left.num_shards, right.num_shards)
        c = int(round(self.k * (left.total + right.total)))
        return {LOCAL: None, BROADCAST: int(b), REPARTITION: c}

    def choose_join(self, left: TableStats, right: TableStats, *,
                    co_located: bool) -> tuple[str, dict]:
        costs = self.join_costs(left, right, co_located=co_located)
        if co_located:
            return LOCAL, costs
        # 平局取广播（实现更简单，且不需要额外的 shuffle 阶段）
        best = min((BROADCAST, REPARTITION), key=lambda s: (costs[s], s != BROADCAST))
        return best, costs

    @staticmethod
    def critical_small_rows(big_rows: int, big_shards: int,
                            k: float = REPARTITION_OVERHEAD) -> float:
        """广播/重分区临界点 m* = k·M / (N − k)。"""
        if big_shards <= k:
            return float("inf")
        return k * big_rows / (big_shards - k)