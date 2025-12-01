"""集群：把复制组、目录、规划器、执行器装配成一个可用的分布式数据库。

对外接口就是一个 SQL 入口 `Cluster.execute(sql)`。内部结构：

    数据组 g1..gN   每个组是一个 Raft 复制组，默认承载一个分片
    目录组 c1       表定义与分片归属（分片号 -> 组），同样是 Raft 复制组
    Cluster 自身    兼任"协调者（coordinator）"：解析 SQL、读目录、裁剪分片、
                    到各组的 Leader 上读写、在本地合并结果

单表查询/写入只访问命中的分片；跨分片 JOIN 由执行引擎按代价模型选 本地化/广播/重分区
策略，所有跨节点搬动的行都记入 TransferCounter（4.4 节指标）。

并发控制：写入采用**乐观并发控制（OCC）**。UPDATE/DELETE 先在分片本地按谓词读取
候选行，再把每行的"读取版本"（该行当前的存储值哈希）放进 Raft 提案；状态机 apply
时逐行比对，只要有一行被并发改过，整条提案作废并返回冲突——这样两行之间的更新不会
互相覆盖，也不会写入基于陈旧快照的结果。
"""

from __future__ import annotations

import hashlib
import json
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .catalog import Catalog, CatalogError
from .costmodel import Plan, TableStats
from .executor import (Agg, Col, Cond, Lit, ShardReader, TransferCounter, collect_aggs,
                       split_predicates_by_names, _owner_of,
                       hash_join, match_all, merge_partials, partial_aggregate, project,
                       row_hash, sort_rows, split_predicates)
from .planner import Planner
from .raftnode import LEADER
from .shard import TableSchema, build_strategy, row_key, stat_key
from .sqlparse import CreateTable, Delete, Insert, Select, SqlError, Update, parse
from .storage import Storage
from .storage_node import StorageNode
from .transport import Transport


class Unavailable(Exception):
    """集群暂时不可用（超时 / 无 Leader / 目录不可读）。即 CAP 中"牺牲可用性"。"""


class WriteConflict(Exception):
    """OCC 冲突：目标行在读取之后被并发修改。"""


@dataclass
class Result:
    ok: bool
    rows: list[dict] | None = None
    affected: int = 0
    error: str | None = None
    plan: dict | None = None
    elapsed_ms: float = 0.0

    def as_dict(self) -> dict:
        return {"ok": self.ok, "rows": self.rows, "affected": self.affected,
                "error": self.error, "plan": self.plan,
                "elapsed_ms": round(self.elapsed_ms, 3)}


class Cluster:
    def __init__(self, num_groups: int = 3, replicas: int = 3, num_catalog: int = 3,
                 data_dir: str | Path = "./data", seed: int = 20261026,
                 election_timeout_ms: float = 250.0, heartbeat_interval_ms: float = 50.0,
                 base_latency_ms: float = 1.0, jitter_ms: float = 2.0,
                 sync: bool = True):
        self.num_groups = num_groups
        self.replicas = replicas
        self.seed = seed
        self.sync = sync
        self.data_dir = Path(data_dir)
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.db_path = self.data_dir / "cluster.db"
        for p in [self.db_path, Path(str(self.db_path) + "-wal"),
                  Path(str(self.db_path) + "-shm")]:
            if p.exists():
                p.unlink()

        self.transport = Transport(seed=seed, base_ms=base_latency_ms, jitter_ms=jitter_ms)
        self.counter = TransferCounter()
        self.nodes: dict[str, StorageNode] = {}
        self.groups: dict[str, list[str]] = {}
        self.schemas: dict[str, TableSchema] = {}
        self.t0 = time.monotonic()
        self._lock = threading.RLock()
        self.history: list[dict] = []
        self.record_history = False

        for g in range(1, num_groups + 1):
            gname = f"g{g}"
            ids = [f"n{g}{r}" for r in range(1, replicas + 1)]
            self.groups[gname] = ids
            for nid in ids:
                self._make_node(nid, gname, ids, election_timeout_ms, heartbeat_interval_ms)
        cat_ids = [f"c{i}" for i in range(1, num_catalog + 1)]
        self.groups["c1"] = cat_ids
        for nid in cat_ids:
            self._make_node(nid, "c1", cat_ids, election_timeout_ms, heartbeat_interval_ms)

        self.catalog = Catalog(self._catalog_read, self._catalog_write)
        self.planner = Planner(self.catalog)

    # ================================================================== 装配
    def _make_node(self, nid: str, gname: str, ids: list[str], eto: float, hb: float) -> None:
        storage = Storage(self.db_path, nid, sync=self.sync)
        self.nodes[nid] = StorageNode(
            nid, gname, ids, self.transport, storage, self.schemas,
            election_timeout_ms=eto, heartbeat_interval_ms=hb, seed=self.seed)

    def start(self) -> "Cluster":
        for n in self.nodes.values():
            n.start()
        return self

    def stop(self) -> None:
        """停止所有节点线程并关闭存储句柄（Windows 上文件句柄不释放会锁住 db 文件）。"""
        for n in self.nodes.values():
            try:
                n.stop()
            except Exception:
                pass
        time.sleep(0.02)                 # 让节点线程从 inbox.get 返回后退出
        for n in self.nodes.values():
            try:
                n.storage.close()
            except Exception:
                pass

    def node(self, nid: str) -> StorageNode:
        return self.nodes[nid]

    # ================================================================== 寻主
    def leader_of(self, group: str, timeout: float = 5.0) -> StorageNode:
        """返回组内可用的 Leader。

        若只剩孤立 Leader（多数派永久失联），说明写入不可能被确认，
        此时**不返回**它——上层会以 Unavailable 失败（而不是挂着等到超时），
        这就是 CAP 中选择 C 而牺牲 A 的具体代码位置。
        """
        deadline = time.monotonic() + timeout
        last = f"组 {group}: 没有可用 Leader"
        while time.monotonic() < deadline:
            for nid in self.groups[group]:
                n = self.nodes[nid]
                if n.raft.role == LEADER and not n.raft.crashed:
                    if getattr(n.raft, "isolated", False):
                        last = f"组 {group}: Leader {nid} 是孤立 Leader（多数派失联）"
                        continue
                    return n
            time.sleep(0.003)
        raise Unavailable(f"{last}（{timeout:.1f} s 内）")

    def wait_ready(self, timeout: float = 20.0) -> None:
        """等每个组都选出 Leader，并且该 Leader 的 NOOP 已被提交。

        只看到 role == Leader 是不够的：新 Leader 要先追加 NOOP 并完成一次多数派
        复制，`commit_index` 才会推进到它自己任期的条目。这里要求
        commit_index >= last_log_index（即日志尾部已全部提交），确保集群
        "可以服务读写"，而不是"刚选出 Leader"。
        """
        deadline = time.monotonic() + timeout
        for g, ids in self.groups.items():
            while time.monotonic() < deadline:
                for nid in ids:
                    n = self.nodes[nid]
                    if (n.raft.role == LEADER and not n.raft.crashed
                            and n.raft.log.last_index > 0
                            and n.raft.log.commit_index >= n.raft.log.last_index):
                        break
                else:
                    time.sleep(0.005)
                    continue
                break
            else:
                raise Unavailable(f"组 {g} 在 {timeout} s 内未就绪")

    def group_status(self) -> dict[str, dict]:
        out = {}
        for g, ids in self.groups.items():
            members = [self.nodes[i].raft.status() for i in ids]
            leader = next((m["id"] for m in members if m["role"] == LEADER), None)
            out[g] = {"leader": leader, "members": members}
        return out

    # ================================================================== 目录
    def _catalog_read(self, keys: list[str]) -> tuple[bool, dict[str, str | None]]:
        try:
            lead = self.leader_of("c1", timeout=3.0)
        except Unavailable:
            return False, {}
        if not lead.raft.read_index(timeout=2.0).get("ok"):
            return False, {}
        return True, {k: lead.storage.kv_get(k) for k in keys}

    def _catalog_write(self, items: dict[str, str | None]) -> tuple[bool, str | None]:
        res = self._propose("c1", {"op": "CATALOG", "items": [[k, v] for k, v in items.items()]})
        return (True, None) if res.get("ok") else (False, res.get("error"))

    # ================================================================== 写
    def _propose(self, group: str, cmd: dict, timeout: float = 5.0) -> dict:
        deadline = time.monotonic() + timeout
        last = {"ok": False, "error": "timeout"}
        while time.monotonic() < deadline:
            try:
                lead = self.leader_of(group, max(0.05, deadline - time.monotonic()))
            except Unavailable:
                last = {"ok": False, "error": "no leader"}
                time.sleep(0.005)
                continue
            res = lead.propose(cmd, timeout=max(0.05, deadline - time.monotonic()))
            if res.get("ok"):
                return res
            last = res
            time.sleep(0.003)
        return last

    # ================================================================== 入口
    def execute(self, sql: str) -> Result:
        t0 = time.perf_counter()
        try:
            stmt = parse(sql)
            if isinstance(stmt, CreateTable):
                res = self._create(stmt)
            elif isinstance(stmt, Insert):
                res = self._insert(stmt)
            elif isinstance(stmt, Update):
                res = self._update(stmt)
            elif isinstance(stmt, Delete):
                res = self._delete(stmt)
            elif isinstance(stmt, Select):
                res = self._select(stmt)
            else:                                    # pragma: no cover
                res = Result(False, error="不支持的语句")
        except SqlError as e:
            res = Result(False, error=f"SQL 错误：{e}")
        except CatalogError as e:
            res = Result(False, error=f"目录不可用：{e}")
        except Unavailable as e:
            res = Result(False, error=f"集群不可用：{e}")
        except KeyError as e:
            res = Result(False, error=f"未知表：{e}")
        res.elapsed_ms = (time.perf_counter() - t0) * 1000.0
        return res

    # ---------------------------------------------------------------- DDL
    def _create(self, st: CreateTable) -> Result:
        n = st.num_shards or self.num_groups
        if n > self.num_groups:
            return Result(False, error=f"分片数 {n} 超过数据组数 {self.num_groups}")
        strategy = build_strategy(st.strategy, n)
        schema = TableSchema(st.table, st.columns, st.types, st.pk, st.shard_key, strategy)
        try:
            self.catalog.create_table(schema)
        except CatalogError as e:
            return Result(False, error=str(e))
        self.schemas[st.table] = schema
        return Result(True, rows=[{"table": st.table, "shards": n,
                                   "strategy": st.strategy}])

    # ---------------------------------------------------------------- 写语句
    def _insert(self, st: Insert) -> Result:
        schema = self.catalog.schema(st.table)
        plan = self.planner.plan_insert(st)
        by_shard: dict[int, list[list[str]]] = {}
        for shard, rec in plan:
            key, value = schema.encode(rec)
            by_shard.setdefault(shard, []).append([key, value])
        for shard in sorted(by_shard):
            group = self.catalog.group_for(st.table, shard)
            res = self._propose(group, {"op": "PUT_ROWS", "table": st.table,
                                        "rows": by_shard[shard]})
            if not res.get("ok"):
                return Result(False, error=f"写入分片 {st.table}#{shard} 失败：{res.get('error')}")
        self.counter.add(len(plan), "write")
        return Result(True, affected=len(plan),
                      plan={"kind": "insert", "shards": sorted(by_shard),
                            "est_rows": 0, "detail": {"routing": "shard_key"}})

    def _update(self, st: Update) -> Result:
        schema = self.catalog.schema(st.table)
        plan = self.planner.plan_update(st)
        total = 0
        for shard in plan.shards:
            group = self.catalog.group_for(st.table, shard)
            lead = self.leader_of(group)
            hits = ShardReader(lead.sm.kv_items, schema).rows(st.where)
            if not hits:
                continue
            new_rows, cas = [], []
            for rec in hits:
                key = row_key(st.table, rec.get(schema.pk))
                old_value = lead.storage.kv_get(key)
                cas.append([key, row_hash(old_value)])
                for col, expr in st.sets:
                    if isinstance(expr, Lit):
                        rec[col] = schema.coerce(col, expr.value)
                    else:
                        v = rec.get(expr.col.name)
                        if v is not None:
                            v = v + expr.value if expr.op == "+" else v - expr.value
                            v = schema.coerce(col, v)
                        rec[col] = v
                new_rows.append(list(schema.encode(rec)))
            res = self._propose(group, {"op": "PUT_ROWS", "table": st.table,
                                        "rows": new_rows, "cas": cas})
            if not res.get("ok"):
                if res.get("conflict"):
                    return Result(False, error=f"写入冲突（分片 {shard}），请重试")
                return Result(False, error=f"更新失败：{res.get('error')}")
            total += len(new_rows)
        self.counter.add(total, "write")
        return Result(True, affected=total, plan=plan.as_dict())

    def _delete(self, st: Delete) -> Result:
        schema = self.catalog.schema(st.table)
        plan = self.planner.plan_delete(st)
        total = 0
        for shard in plan.shards:
            group = self.catalog.group_for(st.table, shard)
            lead = self.leader_of(group)
            hits = ShardReader(lead.sm.kv_items, schema).rows(st.where)
            if not hits:
                continue
            keys, cas = [], []
            for rec in hits:
                key = row_key(st.table, rec.get(schema.pk))
                keys.append(key)
                cas.append([key, row_hash(lead.storage.kv_get(key))])
            res = self._propose(group, {"op": "DEL_ROWS", "table": st.table,
                                        "keys": keys, "cas": cas})
            if not res.get("ok"):
                if res.get("conflict"):
                    return Result(False, error=f"删除冲突（分片 {shard}），请重试")
                return Result(False, error=f"删除失败：{res.get('error')}")
            total += len(keys)
        self.counter.add(total, "write")
        return Result(True, affected=total, plan=plan.as_dict())

    # ---------------------------------------------------------------- 查询
    def _stats(self, table: str) -> TableStats:
        schema = self.catalog.schema(table)
        per = [0] * schema.strategy.num_shards
        for s in range(schema.strategy.num_shards):
            try:
                lead = self.leader_of(self.catalog.group_for(table, s), timeout=2.0)
            except Unavailable:
                continue
            per[s] = lead.sm.rows_of(table)
        return TableStats(table, per)

    def _read_shard(self, table: str, shard: int, where: list[Cond],
                    schema: TableSchema) -> list[dict]:
        """在一个分片上做线性一致读（ReadIndex）后本地过滤。"""
        lead = self.leader_of(self.catalog.group_for(table, shard))
        if not lead.raft.read_index(timeout=3.0).get("ok"):
            raise Unavailable(f"{table}#{shard} 的读取被拒绝")
        rows = ShardReader(lead.sm.kv_items, schema).rows(where)
        self.counter.add(len(rows), "scan")
        return rows

    def _select(self, st: Select) -> Result:
        left = self.catalog.schema(st.table)
        stats = {st.table: self._stats(st.table)}
        if st.join:
            stats[st.join.table] = self._stats(st.join.table)
        plan = self.planner.plan_select(st, stats)
        if st.explain:
            return Result(True, rows=[plan.as_dict()], plan=plan.as_dict())
        if plan.kind == "scan":
            rows = self._select_scan(st, left, plan)
        else:
            rows = self._select_join(st, left, plan)
        return Result(True, rows=rows, plan=plan.as_dict())

    def _select_scan(self, st: Select, schema: TableSchema, plan: Plan) -> list[dict]:
        aggs = collect_aggs(st)
        gcols = [c.name for c in st.group_by]
        raw: list[dict] = []
        states: list[dict] = []
        for shard in plan.shards:
            rows = self._read_shard(schema.name, shard, st.where, schema)
            if aggs:
                states.extend(partial_aggregate(rows, gcols, aggs))   # 部分聚合
            else:
                raw.extend(rows)
        if aggs:
            merged = merge_partials(states, gcols, aggs)
            self.counter.add(len(merged), "aggregate_result")
            out = [project(st, r) for r in merged]
        else:
            out = [project(st, rec) for rec in raw]
        out = sort_rows(out, st.order_by)
        return out[:st.limit] if st.limit is not None else out

    def _select_join(self, st: Select, left: TableSchema, plan: Plan) -> list[dict]:
        join = st.join
        right = self.catalog.schema(join.table)
        # 谓词按"它引用的表"拆分：用**表名与别名**共同判定归属，
        # 否则 `WHERE c.city = 'bj'`（c 是 customers 的别名）会被误判为
        # 不属于任何表而永远留在协调者侧。
        l_names = {st.table} | ({st.alias} if st.alias else set())
        r_names = {join.table} | ({join.alias} if join.alias else set())
        lcond, rest = split_predicates_by_names(st.where, l_names)
        rcond, rest = split_predicates_by_names(rest, r_names)
        # 统一方向：语句主表在左、JOIN 表在右。
        # `join.left` 可能写成 "别名.列"，所以先判断它属于哪张表，而不是与表名直接比较。
        lkey, rkey = join.left.name, join.right.name
        left_owner = _owner_of(join.left, l_names, r_names)
        if left_owner == "right":
            lkey, rkey = rkey, lkey
        shape = plan.detail["join_shape"]
        joined: list[dict] = []
        if shape == "A_shard_local":
            for shard in plan.shards:
                lrows = self._read_shard(left.name, shard, lcond, left)
                rrows = self._read_shard(right.name, shard, rcond, right)
                joined.extend(hash_join(lrows, rrows, lkey, rkey, left.name, right.name))
        elif shape == "B_broadcast":
            ls, rs = self._stats(left.name), self._stats(right.name)
            if ls.total <= rs.total:
                small, small_sc, scond = left.name, left, lcond
                big, big_sc, bcond = right.name, right, rcond
            else:
                small, small_sc, scond = right.name, right, rcond
                big, big_sc, bcond = left.name, left, lcond
            if small == left.name:
                sk, bk = lkey, rkey
                sp, bp = small, big
            else:
                sk, bk = rkey, lkey
                sp, bp = big, small
            small_rows: list[dict] = []
            for s in range(small_sc.strategy.num_shards):
                small_rows.extend(self._read_shard(small, s, scond, small_sc))
            for s in range(big_sc.strategy.num_shards):
                big_rows = self._read_shard(big, s, bcond, big_sc)
                self.counter.add(len(small_rows), "broadcast_copy")      # 广播:m×N
                if small == left.name:
                    joined.extend(hash_join(small_rows, big_rows, sk, bk, sp, bp))
                else:
                    joined.extend(hash_join(big_rows, small_rows, bk, sk, bp, sp))
        else:  # C_repartition
            lrows, rrows = [], []
            for s in range(left.strategy.num_shards):
                lrows.extend(self._read_shard(left.name, s, lcond, left))
            for s in range(right.strategy.num_shards):
                rrows.extend(self._read_shard(right.name, s, rcond, right))
            self.counter.add(len(lrows), "shuffle_left")                 # 重分区:k(M+m)
            self.counter.add(len(rrows), "shuffle_right")
            joined = hash_join(lrows, rrows, lkey, rkey, left.name, right.name)
        joined = [r for r in joined if match_all(rest, r)]
        aggs = collect_aggs(st)
        gcols = [c.name for c in st.group_by]
        if aggs:
            states = partial_aggregate(joined, gcols, aggs)
            merged = merge_partials(states, gcols, aggs)
            self.counter.add(len(merged), "aggregate_result")
            out = [project(st, r) for r in merged]
        else:
            self.counter.add(len(joined), "join_result")
            out = [project(st, r) for r in joined]
        out = sort_rows(out, st.order_by)
        return out[:st.limit] if st.limit is not None else out