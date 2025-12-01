"""查询规划：分片裁剪、策略选择与下推标注。

    route_scan()   谓词里出现分片键 -> 用分片函数算出必须访问的分片
                      点查 1 个；范围谓词在 range 策略下按边界裁剪；否则全分片
    plan_select()  单表：scan；两表：用代价模型在 本地化/广播/重分区 中选最小传输行数
    plan_*()       写语句：同样先裁剪分片（只向命中的分片发提案）

规划器只做决策不碰数据，真实执行在 executor.py；二者共用同一个 Plan 结构，
因此 EXPLAIN 的输出与真实执行一一对应。
"""

from __future__ import annotations

from .costmodel import (BROADCAST, LOCAL, REPARTITION, CostModel, Plan,
                        TableStats)
from .sqlparse import Agg, Col, Cond, Delete, Insert, Lit, Select, Update


class Planner:
    def __init__(self, catalog, cost: CostModel | None = None):
        self.catalog = catalog
        self.cost = cost or CostModel()

    # ------------------------------------------------------------ 分片裁剪
    def route(self, table: str, where: list[Cond]) -> tuple[list[int], dict]:
        sc = self.catalog.schema(table)
        key = sc.shard_key
        eq: Lit | None = None
        low = high = None
        for c in where:
            if isinstance(c.left, Col) and c.left.name == key and isinstance(c.right, Lit):
                if c.op == "=":
                    eq = c.right
                elif c.op in (">", ">="):
                    low = c.right.value
                elif c.op in ("<", "<="):
                    high = c.right.value
        if eq is not None:
            return [sc.strategy.shard_of(eq.value)], {
                "routing": "point", "shard_key": key, "value": eq.value}
        if (low is not None or high is not None) and sc.strategy.supports_range:
            return sc.strategy.groups_for_range(low, high), {
                "routing": "range_prune", "shard_key": key, "low": low, "high": high}
        return list(range(sc.strategy.num_shards)), {
            "routing": "scatter", "shard_key": key}

    # ------------------------------------------------------------ SELECT
    def plan_select(self, sel: Select, stats: dict[str, TableStats]) -> Plan:
        left = stats[sel.table]
        shards, info = self.route(sel.table, sel.where)
        aggs = [i.expr.func for i in sel.items if isinstance(i.expr, Agg)]
        common = {"routing": info, "pushed_predicates": len(sel.where),
                  "aggregates": aggs, "group_by": [str(c) for c in sel.group_by],
                  "visited_groups": [self.catalog.group_for(sel.table, s) for s in shards]}
        if sel.join is None:
            return Plan(kind="scan", shards=shards, est_rows=0, detail=common)
        sl = self.catalog.schema(sel.table)
        sr = self.catalog.schema(sel.join.table)
        on = sel.join
        cols = {c.name for c in (on.left, on.right) if isinstance(c, Col)}
        co_located = (sl.shard_key == sr.shard_key and sl.shard_key in cols
                      and sl.strategy.num_shards == sr.strategy.num_shards
                      and sl.strategy.describe() == sr.strategy.describe())
        kind, costs = self.cost.choose_join(left, stats[on.table], co_located=co_located)
        detail = dict(common)
        detail["join"] = {"left": sel.table, "right": on.table, "on": f"{on.left} = {on.right}",
                          "co_located": co_located}
        detail["join_shape"] = kind
        return Plan(kind={"A_shard_local": "local_join", "B_broadcast": "broadcast_join",
                          "C_repartition": "repartition_join"}[kind],
                    shards=shards, est_rows=costs[kind] or 0, detail=detail,
                    alternatives=[{"kind": k, "rows": v} for k, v in costs.items()])

    # ------------------------------------------------------------ 写语句
    def plan_insert(self, ins: Insert) -> list[tuple[int, dict]]:
        """逐行决定落到哪个分片（复用的路由函数与查询一致）。"""
        sc = self.catalog.schema(ins.table)
        out = []
        for vals in ins.rows:
            rec = {c: sc.coerce(c, v) for c, v in zip(ins.columns, vals)}
            for c in sc.columns:
                rec.setdefault(c, None)
            out.append((sc.shard_of(rec), rec))
        return out

    def plan_update(self, upd: Update) -> Plan:
        shards, info = self.route(upd.table, upd.where)
        return Plan(kind="update", shards=shards,
                    detail={"routing": info, "pushed_predicates": len(upd.where),
                            "visited_groups": [self.catalog.group_for(upd.table, s)
                                               for s in shards]})

    def plan_delete(self, dele: Delete) -> Plan:
        shards, info = self.route(dele.table, dele.where)
        return Plan(kind="delete", shards=shards,
                    detail={"routing": info, "pushed_predicates": len(dele.where),
                            "visited_groups": [self.catalog.group_for(dele.table, s)
                                               for s in shards]})