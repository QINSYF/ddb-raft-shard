"""分片策略与表结构：分片函数、范围裁剪、行编码。

两种策略实现同一接口，因此分片数 N 可配置、策略可切换：

    Strategy.shard_of(key)                 -> 分片号 [0, N)
    Strategy.groups_for_range(low, high)   -> 范围谓词可能命中的分片（仅 range 能裁剪）

行的存储编码（每个分片副本的状态机就是一个键值空间）：

    行键   r:<table>:<pk>  -> {"列": "字符串值", ...}（缺列按 NULL 存）
    统计键 s:<table>       -> {"rows": n}（分片本地行数，供代价模型与倾斜度量）

"一行 = 一个键"意味着一行的写入恰好是一条 Raft 提案，单行写入因此天然具备
原子性与线性一致性；多条记录的语句逐行独立提交，语句级原子性不在本系统范围内。

范围比较用 `sort_key()` 归一化：数字零填充成定长串（保证 "9" < "10"），
字符串加前缀避免与数字混排。
"""

from __future__ import annotations

import bisect
import hashlib
import json
from dataclasses import dataclass
from typing import Any, Iterable

ROW_PREFIX = "r:"
STAT_PREFIX = "s:"


# ====================================================================== 值归一化
def norm(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    return str(value)


def to_type(value: Any) -> Any:
    if not isinstance(value, str):
        return value
    if value == "NULL":
        return None
    try:
        return int(value)
    except ValueError:
        pass
    try:
        return float(value)
    except ValueError:
        return value


def sort_key(value: Any) -> str:
    v = norm(value)
    try:
        f = float(v)
    except ValueError:
        return "s:" + v
    return f"n:{f + 10 ** 12:020.6f}"


# ====================================================================== 分片策略
class Strategy:
    label = "base"
    supports_range = False

    def __init__(self, num_shards: int):
        if num_shards < 1:
            raise ValueError("num_shards must be >= 1")
        self.num_shards = num_shards

    def shard_of(self, key_value: Any) -> int:
        raise NotImplementedError

    def groups_for_range(self, low: Any, high: Any) -> list[int]:
        raise NotImplementedError

    def describe(self) -> dict:
        return {"kind": self.label, "num_shards": self.num_shards}


class HashStrategy(Strategy):
    """一致性哈希（每分片 64 个虚拟节点）。

    N -> N+1 扩容时只有落在新增弧段上的键迁移，理论迁移比例 = 1/(N+1)；
    N=3 -> 4 时为 25%，E7 实验以它为对照。
    """

    label = "hash"
    VNODES = 256

    def __init__(self, num_shards: int):
        super().__init__(num_shards)
        ring = sorted((self._h(f"s{s}-v{v}"), s)
                      for s in range(num_shards) for v in range(self.VNODES))
        self._ring = ring
        self._points = [p for p, _ in ring]

    @staticmethod
    def _h(text: str) -> int:
        return int.from_bytes(hashlib.sha256(text.encode()).digest()[:8], "big")

    def shard_of(self, key_value: Any) -> int:
        i = bisect.bisect_left(self._points, self._h(norm(key_value)))
        return self._ring[0 if i == len(self._points) else i][1]

    def describe(self) -> dict:
        d = super().describe()
        d["virtual_nodes"] = self.VNODES
        return d


class RangeStrategy(Strategy):
    """范围分片：按分片键值域切成 N 段，边界取均匀分位数。"""

    label = "range"
    supports_range = True

    def __init__(self, num_shards: int, boundaries: list[Any] | None = None,
                 sample_keys: Iterable[Any] | None = None):
        super().__init__(num_shards)
        if boundaries is not None:
            self.boundaries = [sort_key(b) for b in boundaries]
        else:
            keys = sorted(sort_key(k) for k in (sample_keys or []))
            self.boundaries = ([keys[int(len(keys) * i / num_shards)]
                                for i in range(1, num_shards)] if keys else [])

    def shard_of(self, key_value: Any) -> int:
        return min(bisect.bisect_left(self.boundaries, sort_key(key_value)),
                   self.num_shards - 1)

    def groups_for_range(self, low: Any, high: Any) -> list[int]:
        lo = 0 if low is None else bisect.bisect_left(self.boundaries, sort_key(low))
        hi = self.num_shards if high is None else min(
            self.num_shards, bisect.bisect_right(self.boundaries, sort_key(high)) + 1)
        return list(range(min(lo, self.num_shards - 1), max(lo + 1, hi)))

    def describe(self) -> dict:
        d = super().describe()
        d["boundaries"] = [b[2:] if isinstance(b, str) else b for b in self.boundaries]
        return d


def build_strategy(kind: str, num_shards: int, *,
                   sample_keys: Iterable[Any] | None = None,
                   boundaries: list[Any] | None = None) -> Strategy:
    if kind == "hash":
        return HashStrategy(num_shards)
    if kind == "range":
        return RangeStrategy(num_shards, boundaries=boundaries, sample_keys=sample_keys)
    raise ValueError(f"unknown shard strategy: {kind}")


# ====================================================================== 表结构
def row_key(table: str, pk: Any) -> str:
    return f"{ROW_PREFIX}{table}:{norm(pk)}"


def stat_key(table: str) -> str:
    return f"{STAT_PREFIX}{table}"


def decode_row_key(key: str) -> tuple[str, str] | None:
    if not key.startswith(ROW_PREFIX):
        return None
    table, _, pk = key[len(ROW_PREFIX):].partition(":")
    return table, pk


@dataclass
class TableSchema:
    name: str
    columns: list[str]
    types: dict[str, str]
    pk: str
    shard_key: str
    strategy: Strategy

    def encode(self, rec: dict) -> tuple[str, str]:
        value = {c: norm(rec.get(c)) for c in self.columns}
        return row_key(self.name, rec.get(self.pk)), json.dumps(value, ensure_ascii=False)

    def decode(self, raw: str) -> dict:
        value = json.loads(raw)
        return {c: to_type(value.get(c, "NULL")) for c in self.columns}

    def coerce(self, col: str, value: Any) -> Any:
        """按列声明类型转换字面量，避免 '10' 与 10 比较失败。"""
        if value is None:
            return None
        t = self.types.get(col, "str")
        try:
            if t == "int":
                return int(float(value))
            if t == "float":
                return float(value)
        except (TypeError, ValueError):
            return value
        return str(value)

    def shard_of(self, rec: dict) -> int:
        return self.strategy.shard_of(rec.get(self.shard_key))

    def describe(self) -> dict:
        return {"table": self.name, "columns": list(self.columns),
                "types": dict(self.types), "pk": self.pk,
                "shard_key": self.shard_key, "strategy": self.strategy.describe()}

    @staticmethod
    def from_desc(desc: dict) -> "TableSchema":
        st = desc["strategy"]
        strat = build_strategy(st["kind"], st["num_shards"],
                               boundaries=st.get("boundaries"))
        return TableSchema(desc["table"], list(desc["columns"]),
                           dict(desc.get("types", {})), desc["pk"],
                           desc["shard_key"], strat)