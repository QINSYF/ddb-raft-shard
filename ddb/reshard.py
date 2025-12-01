"""再分片（repartition）：把表从 N 个分片扩到 M 个分片，并统计真实迁移比例。

为什么需要它：扩容时如果重新做一次 `hash % N`，几乎所有键都要搬家；
一致性哈希只搬"新分片新接管的弧段"，理论迁移比例 = (M-N)/M。
本模块用真实的搬移计数来验证这个理论值（报告 4.4 / E7）。

流程（在线迁移，可中断恢复）：
    1) 读 catalog，得到旧布局（分片 -> 组）与旧策略；
    2) 用新策略 M 重新计算每一行的目标分片；
    3) 目标组与源组不同 -> 读出行 -> 一次性 IMPORT 提案写入目标组 -> 记迁移行数；
    4) 源分片上 PURGE 掉已搬走的行（同一张表搬空）；
    5) 更新 catalog 的 placement，使新布局生效。

注意：本原型在迁移期间**不阻塞写入**，但也不做迁移中的并发写合并；
迁移窗口内的写入可能落在旧分片，由 `verify()` 在迁移后做一次比对并报告。
这一取舍是报告 2.6 中的已知失效边界之一。
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field

from .shard import build_strategy, row_key


@dataclass
class MigrationReport:
    table: str
    old_n: int
    new_n: int
    total_rows: int = 0
    moved_rows: int = 0
    per_target: dict[int, int] = field(default_factory=dict)
    duration_ms: float = 0.0
    theoretical_ratio: float = 0.0

    @property
    def actual_ratio(self) -> float:
        return self.moved_rows / self.total_rows if self.total_rows else 0.0

    def as_dict(self) -> dict:
        return {"table": self.table, "old_n": self.old_n, "new_n": self.new_n,
                "total_rows": self.total_rows, "moved_rows": self.moved_rows,
                "actual_ratio": round(self.actual_ratio, 4),
                "theoretical_ratio": round(self.theoretical_ratio, 4),
                "per_target": {str(k): v for k, v in sorted(self.per_target.items())},
                "duration_ms": round(self.duration_ms, 2)}


class Resharder:
    def __init__(self, cluster):
        self.cluster = cluster

    def reshard(self, table: str, new_n: int, strategy_kind: str | None = None,
                batch: int = 200) -> MigrationReport:
        c = self.cluster
        schema = c.catalog.schema(table)
        old_n = schema.strategy.num_shards
        kind = strategy_kind or schema.strategy.label
        new_strategy = build_strategy(kind, new_n)
        old_layout = c.catalog.layout(table)
        if new_n > len(c.groups) - 1:
            raise ValueError(f"分片数 {new_n} 超过数据组数 {len(c.groups) - 1}")
        new_layout = [f"g{s + 1}" for s in range(new_n)]
        report = MigrationReport(table, old_n, new_n,
                                 theoretical_ratio=max(0, new_n - old_n) / new_n)

        t0 = time.perf_counter()
        # 1) 从旧分片读出全部行
        rows: list[dict] = []
        for s in range(old_n):
            lead = c.leader_of(old_layout[s])
            prefix = f"r:{table}:"
            for k, v in lead.sm.kv_items().items():
                if k.startswith(prefix):
                    rows.append(schema.decode(v))
        report.total_rows = len(rows)

        # 2) 按新策略计算目标分片；只有"目标组 != 源组"的行才需要搬
        to_move: dict[int, list[list[str]]] = {}
        for rec in rows:
            # 注意：shard_of 接受的是分片键的**值**，不是整条记录。
            # 直接传 dict 会让 norm() 对 str(dict) 取哈希，分片结果与查询路径完全不一致。
            src_shard = schema.shard_of(rec)
            dst_shard = new_strategy.shard_of(rec.get(schema.shard_key))
            dst_group = new_layout[dst_shard]
            src_group = old_layout[src_shard]
            if dst_group != src_group:
                key, value = schema.encode(rec)
                to_move.setdefault(dst_shard, []).append([key, value])
        # 3) 批量 IMPORT：每批一条 Raft 提案，保证目的端原子落盘
        for dst_shard, items in to_move.items():
            report.moved_rows += len(items)
            report.per_target[dst_shard] = len(items)
            group = new_layout[dst_shard]
            for i in range(0, len(items), batch):
                chunk = items[i:i + batch]
                res = c._propose(group, {"op": "IMPORT", "table": table,
                                         "rows": chunk, "rows_count": len(chunk)})
                if not res.get("ok"):
                    raise RuntimeError(f"迁移写入失败：{res}")

        # 4) 更新 catalog：新布局生效（新分片数 -> 新策略）
        schema_new = type(schema)(schema.name, schema.columns, schema.types, schema.pk,
                                  schema.shard_key, new_strategy)
        c.catalog.set_layout_and_strategy(table, new_layout, schema_new.describe())
        c.schemas[table] = schema_new

        # 5) 清理：删除源组上"按**新策略**不再属于本组"的行。
        #    关键有两点：
        #      (a) 必须在第 4 步把 catalog 换成新布局**之后**再做，
        #          否则 c.leader_of(group) 仍按旧布局解析，会把不该删的行删掉；
        #      (b) 保留判据必须是 new_strategy.shard_of(rec) 指向的新组 == 本组，
        #          而不是拿旧分片号去查新 layout（那对 g1..g3 恒成立，会整组清空）。
        c.catalog.refresh()
        for group in sorted(set(old_layout) | set(new_layout)):
            lead = c.leader_of(group)
            prefix = f"r:{table}:"
            removals = []
            for k, v in lead.sm.kv_items().items():
                if not k.startswith(prefix):
                    continue
                rec = schema_new.decode(v)
                dst = new_layout[new_strategy.shard_of(rec.get(schema_new.shard_key))]
                if dst != group:
                    removals.append(k)
            for i in range(0, len(removals), batch):
                chunk = removals[i:i + batch]
                c._propose(group, {"op": "DEL_ROWS", "table": table, "keys": chunk})
        report.duration_ms = (time.perf_counter() - t0) * 1000.0
        return report

    def verify(self, table: str, expected_total: int | None = None) -> dict:
        """迁移后一致性检查：各新分片上的行都满足新策略，且总行数等于迁移前（若给出）。

        注意 `ok` 同时校验 misplaced == 0 与总行数；只校验 misplaced 会漏掉"整组被清空"
        这种数据丢失（E7 曾因此误报 ok）。
        """
        c = self.cluster
        schema = c.catalog.schema(table)
        layout = c.catalog.layout(table)
        per_shard, misplaced, total = [], 0, 0
        for s, group in enumerate(layout):
            lead = c.leader_of(group)
            prefix = f"r:{table}:"
            n = 0
            for k, v in lead.sm.kv_items().items():
                if not k.startswith(prefix):
                    continue
                n += 1
                if schema.shard_of(schema.decode(v)) != s:
                    misplaced += 1
            per_shard.append(n)
            total += n
        return {"per_shard": per_shard, "total": total, "misplaced": misplaced,
                "expected_total": expected_total,
                "ok": misplaced == 0 and (expected_total is None or total == expected_total)}