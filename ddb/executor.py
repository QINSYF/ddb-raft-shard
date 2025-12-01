"""分布式执行引擎：谓词下推、部分聚合、三种跨分片 JOIN。

一次 SELECT 的请求路径（对应报告图 2-2）：

    Client.query(sql)
      └─ Cluster.query
           ├─ Catalog.refresh            # 读 catalog 组（ReadIndex）
           ├─ Planner.plan_select        # 裁剪分片 + 选 JOIN 策略
           ├─ 各命中的分片：scan(下推谓词) + partial_aggregate（本地预聚合）
           └─ 协调者：merge_partials / join_* + 投影 + 排序 + LIMIT

所有"跨节点搬动的行"都经过 `TransferCounter`，它就是 4.4 节的度量与 4.6 对拍表的来源。
"""

from __future__ import annotations

import json
import hashlib
import threading
from dataclasses import dataclass, field
from typing import Any, Callable, Iterable

from .shard import decode_row_key, norm, to_type
from .sqlparse import Agg, Arith, Col, Cond, Lit, Select, SelectItem


# ====================================================================== 计数
class TransferCounter:
    """跨节点搬动的行数。只统计"行"，不统计控制消息与心跳。"""

    def __init__(self):
        self._lock = threading.Lock()
        self.rows = 0
        self.by_stage: dict[str, int] = {}

    def add(self, n: int, stage: str) -> None:
        with self._lock:
            self.rows += n
            self.by_stage[stage] = self.by_stage.get(stage, 0) + n

    def reset(self) -> None:
        with self._lock:
            self.rows = 0
            self.by_stage.clear()

    def as_dict(self) -> dict:
        with self._lock:
            return {"rows": self.rows, "by_stage": dict(self.by_stage)}


# ====================================================================== 谓词
def _cmp(lhs: Any, op: str, rhs: Any) -> bool:
    if lhs is None or rhs is None:
        return False
    if op == "=":
        return lhs == rhs
    if op in ("<>", "!="):
        return lhs != rhs
    try:
        if op == ">":
            return lhs > rhs
        if op == ">=":
            return lhs >= rhs
        if op == "<":
            return lhs < rhs
        if op == "<=":
            return lhs <= rhs
    except TypeError:
        lhs, rhs = str(lhs), str(rhs)
        return {"<": lhs < rhs, ">": lhs > rhs, "<=": lhs <= rhs, ">=": lhs >= rhs}.get(op, False)
    return False


def eval_cond(cond: Cond, rec: dict, table: str | None = None) -> bool:
    """单行求值。`table` 用于过滤不属于本表的限定列（JOIN 时使用）。"""
    if isinstance(cond.left, Col) and cond.left.table and table and \
            cond.left.table != table:
        return True
    left = cond.left
    lv = rec.get(left.name) if isinstance(left, Col) else (left.value if isinstance(left, Lit) else left)
    if cond.kind == "in":
        return lv in cond.right
    if cond.kind == "is_null":
        return lv is None if cond.op == "IS" else lv is not None
    right = cond.right
    rv = rec.get(right.name) if isinstance(right, Col) else (
        right.value if isinstance(right, Lit) else right)
    return _cmp(lv, cond.op, rv)


def match_all(conds: Iterable[Cond], rec: dict, table: str | None = None) -> bool:
    return all(eval_cond(c, rec, table) for c in conds)


def _owner_of(col, left_names: set[str], right_names: set[str]) -> str | None:
    """判断一个带限定的列属于左表还是右表。

    `o.cid` 里的 `o` 可能是表名（orders）也可能是别名——两者都在 `*_names` 里，
    因此这里只做集合查表，不做字符串相等比较（那正是之前的 bug 来源）。
    """
    t = getattr(col, "table", None)
    if not t:
        return None
    if t in right_names and t not in left_names:
        return "right"
    if t in left_names and t not in right_names:
        return "left"
    # 两侧都能匹配（理论上不应发生）：以左优先
    return "left" if t in left_names else "right"


def split_predicates_by_names(where: list[Cond],
                              names: set[str]) -> tuple[list[Cond], list[Cond]]:
    """按"谓词引用的表/别名是否都属于给定集合"拆分。

    与 `split_predicates` 的区别：这里整组接受表名与别名的集合，
    因此 `WHERE c.city = 'bj'`（c 为别名）、`WHERE customers.city = 'bj'`
    （表名）都能被正确归属到同一侧。
    """
    local, residual = [], []
    for c in where:
        named = [c.left] + (list(c.right) if isinstance(c.right, list) else [c.right])
        tables = {x.table for x in named if isinstance(x, Col) and x.table}
        if not tables or tables <= names:
            local.append(c)
        else:
            residual.append(c)
    return local, residual


def split_predicates(where: list[Cond], table: str, alias: str | None = None) -> tuple[list[Cond], list[Cond]]:
    """按"是否只涉及单表"拆分谓词，用于下推决定哪些能留给分片本地过滤。"""
    local, residual = [], []
    for c in where:
        named = [c.left] + (list(c.right) if isinstance(c.right, list) else [c.right])
        tables = {x.table for x in named if isinstance(x, Col) and x.table}
        if not tables or tables <= {table, alias}:
            local.append(c)
        else:
            residual.append(c)
    return local, residual


# ====================================================================== 行
ROW_KEY = "__key"


class ShardReader:
    """一个分片副本上的表视图：把键值空间还原成行，并在本地做谓词过滤。"""

    def __init__(self, kv_items: Callable[[], dict[str, str]], schema):
        self._kv = kv_items
        self.schema = schema

    def rows(self, where: list[Cond], columns: list[str] | None = None) -> list[dict]:
        """谓词下推：只有命中的行会被返回（也就是只有它们跨节点传输）。"""
        out = []
        prefix = f"r:{self.schema.name}:"
        for k, v in self._kv().items():
            if not k.startswith(prefix):
                continue
            rec = self.schema.decode(v)
            if where and not match_all(where, rec):
                continue
            if columns is not None:
                rec = {c: rec.get(c) for c in columns}
            out.append(rec)
        return out

    def count(self) -> int:
        prefix = f"r:{self.schema.name}:"
        return sum(1 for k in self._kv() if k.startswith(prefix))


# ====================================================================== 聚合
@dataclass
class AggSpec:
    func: str
    arg: str | None
    label: str

    @property
    def sum_key(self) -> str:
        return f"{self.label}#sum"

    @property
    def cnt_key(self) -> str:
        return f"{self.label}#n"

    @property
    def val_key(self) -> str:
        return f"{self.label}#v"


def collect_aggs(sel: Select) -> list[AggSpec]:
    return [AggSpec(i.expr.func, i.expr.arg.name if i.expr.arg else None, i.out_name())
            for i in sel.items if isinstance(i.expr, Agg)]


def _new_state(specs: list[AggSpec]) -> dict:
    st: dict[str, Any] = {}
    for a in specs:
        if a.func in ("SUM", "AVG"):
            st[a.sum_key] = 0
            st[a.cnt_key] = 0
        elif a.func == "COUNT":
            st[a.cnt_key] = 0
        else:
            st[a.val_key] = None
    return st


def _fold(st: dict, specs: list[AggSpec], rec: dict) -> None:
    for a in specs:
        if a.func == "COUNT":
            st[a.cnt_key] += 1 if a.arg is None else (0 if rec.get(a.arg) is None else 1)
            continue
        v = rec.get(a.arg)
        if v is None:
            continue
        if a.func in ("SUM", "AVG"):
            st[a.sum_key] += v
            st[a.cnt_key] += 1
        elif a.func == "MIN":
            st[a.val_key] = v if st[a.val_key] is None else min(st[a.val_key], v)
        elif a.func == "MAX":
            st[a.val_key] = v if st[a.val_key] is None else max(st[a.val_key], v)


def partial_aggregate(rows: list[dict], group_cols: list[str],
                      specs: list[AggSpec]) -> list[dict]:
    """分片本地预聚合，返回中间态（可加量），协调者据此再合并。"""
    buckets: dict[tuple, dict] = {}
    for rec in rows:
        gk = tuple(rec.get(c) for c in group_cols)
        st = buckets.get(gk)
        if st is None:
            st = _new_state(specs)
            st["_g"] = gk
            st["_gcols"] = {c: rec.get(c) for c in group_cols}
            buckets[gk] = st
        _fold(st, specs, rec)
    return list(buckets.values())


def merge_partials(states: list[dict], group_cols: list[str],
                   specs: list[AggSpec]) -> list[dict]:
    """协调者合并各分片的中间态，输出最终聚合结果行。"""
    buckets: dict[tuple, dict] = {}
    for p in states:
        gk = p["_g"]
        dst = buckets.get(gk)
        if dst is None:
            dst = _new_state(specs)
            dst["_gcols"] = p["_gcols"]
            buckets[gk] = dst
        for a in specs:
            if a.func == "COUNT":
                dst[a.cnt_key] += p.get(a.cnt_key, 0)
            elif a.func in ("SUM", "AVG"):
                dst[a.sum_key] += p.get(a.sum_key, 0)
                dst[a.cnt_key] += p.get(a.cnt_key, 0)
            elif a.func == "MIN":
                v = p.get(a.val_key)
                dst[a.val_key] = v if dst[a.val_key] is None else (
                    dst[a.val_key] if v is None else min(dst[a.val_key], v))
            elif a.func == "MAX":
                v = p.get(a.val_key)
                dst[a.val_key] = v if dst[a.val_key] is None else (
                    dst[a.val_key] if v is None else max(dst[a.val_key], v))
    out = []
    for st in buckets.values():
        row = dict(st["_gcols"])
        for a in specs:
            if a.func == "COUNT":
                row[a.label] = st[a.cnt_key]
            elif a.func == "SUM":
                row[a.label] = st[a.sum_key]
            elif a.func == "AVG":
                row[a.label] = (st[a.sum_key] / st[a.cnt_key]) if st[a.cnt_key] else None
            else:
                row[a.label] = st[a.val_key]
        out.append(row)
    return out


# ====================================================================== 投影 / 排序
_MISSING = object()


def _lookup_col(rec: dict, col) -> Any:
    """在 JOIN 结果行里查一个列。

    `hash_join` 的产物里同一列可能以三种键存在：`列名`、`表名.列名`、`别名.列名`。
    这里按"限定名优先、裸列名兜底"的顺序查找，避免 `SELECT c.city` 取不到值。
    """
    name = col.name
    if col.table:
        for k in (f"{col.table}.{name}", name):
            if k in rec:
                return rec[k]
        return _MISSING
    if name in rec:
        return rec[name]
    for k in rec:
        if k.endswith("." + name):
            return rec[k]
    return _MISSING


def project(sel: Select, rec: dict) -> dict:
    """SELECT 列表投影；结果行使用"输出名"（别名或列名），聚合结果同样适用。"""
    if any(isinstance(i.expr, Col) and i.expr.name == "*" for i in sel.items):
        return {k: v for k, v in rec.items() if k != ROW_KEY}
    out: dict[str, Any] = {}
    for item in sel.items:
        if isinstance(item.expr, Col):
            v = _lookup_col(rec, item.expr)
            if v is not _MISSING:
                out[item.out_name()] = v
        elif isinstance(item.expr, Lit):
            out[item.out_name()] = item.expr.value
        else:                                     # 聚合项：值已在聚合结果行中
            key = item.out_name()
            if key in rec:
                out[key] = rec[key]
    return out


def _sort_value(v: Any):
    # SQL 语义：NULL 是最小值。升序时排最前、降序时（reverse=True）排最后，
    # 与 SQLite 的 ORDER BY 一致；旧实现把 NULL 当作"排最后"，与基线对拍不符。
    return (0, 0) if v is None else (1, v)


def sort_rows(rows: list[dict], order_by: list[tuple[Any, str]]) -> list[dict]:
    for term, direction in reversed(order_by):
        if isinstance(term, SelectItem):
            name = term.out_name()
        elif isinstance(term, Col):
            name = term.name
        else:
            name = str(term)
        rows.sort(key=lambda r: _sort_value(r.get(name)), reverse=(direction == "DESC"))
    return rows


# ====================================================================== JOIN
def hash_join(left: list[dict], right: list[dict], lcol: str, rcol: str,
              prefix_l: str, prefix_r: str) -> list[dict]:
    """等值哈希连接；两边同名列保留右表值，同时提供带表前缀的限定名。"""
    index: dict[Any, list[dict]] = {}
    for r in right:
        index.setdefault(norm(r.get(rcol)), []).append(r)
    out = []
    for l in left:
        for r in index.get(norm(l.get(lcol)), ()):
            merged = dict(r)
            for k, v in l.items():
                if k in merged:
                    merged[f"{prefix_l}.{k}"] = v
                else:
                    merged[k] = v
            for k, v in r.items():
                merged[f"{prefix_r}.{k}"] = v
            out.append(merged)
    return out


def apply_arith(base: Any, op: str, value: Any) -> Any:
    if base is None:
        return None
    try:
        return base + value if op == "+" else base - value
    except TypeError:
        b = float(base)
        return b + value if op == "+" else b - value


def row_hash(value: str | None) -> str:
    """行当前值的短哈希，用作乐观并发控制的"版本"。"""
    if value is None:
        return ""
    return hashlib.sha1(value.encode()).hexdigest()[:16]


def parse_kv_json(value: str) -> dict:
    return json.loads(value)