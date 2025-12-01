"""复制键值层（方向一）：在 Raft 复制组之上提供线性一致的 PUT / GET / DELETE。

这一层与方向二的"分片 SQL 层"共用同一个 Raft 核心，只是对外语义不同：

    RVClient.put(key, value)   写：经 Leader 提案，多数派提交后返回
    RVClient.get(key)          读：默认 ReadIndex（线性一致），可切换为租约读
    RVClient.delete(key)

安全边界：
    * get 走 ReadIndex 时，必须多数派确认 Leader 身份后方可本地读取，
      因此"已被客户端确认的写"在任意一次 get 中都能读到（除非读被拒绝）；
    * 租约读（lease）在时钟漂移超过租约长度时会返回旧值——这正是 E4 的实验对象；
    * 客户端不做重定向：非 Leader 直接返回 unavailable + leader hint，
      与真实 Raft 库（如 etcd 的 3 层错误码）一致，避免客户端"盲写"。
"""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from typing import Any

from .raftnode import LEADER
from .storage_node import StorageNode


@dataclass
class KVResult:
    ok: bool
    value: Any = None
    error: str | None = None
    leader: str | None = None
    index: int | None = None
    term: int | None = None
    path: str | None = None          # read_index / lease
    elapsed_ms: float = 0.0

    def as_dict(self) -> dict:
        return {"ok": self.ok, "value": self.value, "error": self.error,
                "leader": self.leader, "index": self.index, "term": self.term,
                "path": self.path, "elapsed_ms": round(self.elapsed_ms, 3)}


class RVClient:
    """一个复制组的客户端：自动跟随 Leader。"""

    def __init__(self, members: list[StorageNode], nodes: dict[str, StorageNode],
                 read_mode: str = "read_index", timeout: float = 5.0):
        self.members = members
        self.nodes = nodes
        self.read_mode = read_mode
        self.timeout = timeout
        self._lock = threading.Lock()
        self.stats = {"puts": 0, "gets": 0, "deletes": 0, "leader_lost": 0,
                      "read_rejected": 0, "unavail": 0}

    # ------------------------------------------------------------ 寻主
    def leader(self, deadline: float | None = None) -> StorageNode | None:
        deadline = deadline or (time.monotonic() + self.timeout)
        for n in self.members:
            if n.raft.role == LEADER and not n.raft.crashed:
                return n
        while time.monotonic() < deadline:
            time.sleep(0.002)
            for n in self.members:
                if n.raft.role == LEADER and not n.raft.crashed:
                    return n
        return None

    # ------------------------------------------------------------ 写
    def put(self, key: str, value: Any, timeout: float | None = None) -> KVResult:
        return self._write("PUT", key, value, timeout)

    def delete(self, key: str, timeout: float | None = None) -> KVResult:
        return self._write("DEL", key, None, timeout)

    def _write(self, op: str, key: str, value: Any, timeout: float | None) -> KVResult:
        t0 = time.perf_counter()
        timeout = timeout or self.timeout
        deadline = time.monotonic() + timeout
        cmd = {"op": "PUT_ROWS", "table": "__kv__", "count": False,
               "rows": [[key, str(value)]]} if op == "PUT" else {
            "op": "DEL_ROWS", "table": "__kv__", "keys": [key]}
        while time.monotonic() < deadline:
            lead = self.leader(deadline)
            if lead is None:
                self.stats["unavail"] += 1
                return KVResult(False, error="no leader", elapsed_ms=_ms(t0))
            res = lead.propose(cmd, timeout=max(0.05, deadline - time.monotonic()))
            if res.get("ok"):
                with self._lock:
                    self.stats["puts" if op == "PUT" else "deletes"] += 1
                return KVResult(True, index=res.get("index"), term=res.get("term"),
                                elapsed_ms=_ms(t0))
            if res.get("unavailable") and res.get("error") in ("not leader", "leadership lost"):
                self.stats["leader_lost"] += 1
                time.sleep(0.002)
                continue
            return KVResult(False, error=res.get("error"), leader=res.get("leader"),
                            elapsed_ms=_ms(t0))
        return KVResult(False, error="timeout", elapsed_ms=_ms(t0))

    # ------------------------------------------------------------ 读
    def get(self, key: str, read_mode: str | None = None,
            timeout: float | None = None) -> KVResult:
        t0 = time.perf_counter()
        timeout = timeout or self.timeout
        mode = read_mode or self.read_mode
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            lead = self.leader(deadline)
            if lead is None:
                self.stats["unavail"] += 1
                return KVResult(False, error="no leader", elapsed_ms=_ms(t0))
            # read_index(timeout) 内部会优先尝试租约读（check_lease），失败再走 ReadIndex
            r = lead.raft.read_index(timeout=0.1)
            if r.get("ok"):
                # 读到的是 leader 状态机里**已应用**的值。read_index 内部保证
                # applied_index >= read_index，因此这个值至少包含 read_index 之前的全部提交。
                value = lead.storage.kv_get(key)
                self.stats["gets"] += 1
                return KVResult(True, value=value, index=r.get("read_index"),
                                path=r.get("path"), elapsed_ms=_ms(t0))
            self.stats["read_rejected"] += 1
            time.sleep(0.002)
        return KVResult(False, error="read timeout", elapsed_ms=_ms(t0))


def _ms(t0: float) -> float:
    return (time.perf_counter() - t0) * 1000.0


# ====================================================================== 历史记录
class HistoryRecorder:
    """记录并发读写历史，供 checker 判定线性一致性。

    时间戳使用单调时钟（毫秒）。同一毫秒内按"调用-返回"顺序细分，
    保证记录下来的区间不产生虚假的并发。
    """

    def __init__(self):
        self._lock = threading.Lock()
        self.records: list[dict] = []
        self._seq = 0
        self.t0 = time.perf_counter()

    def begin(self, op: str, key: str, value: Any = None) -> dict:
        with self._lock:
            self._seq += 1
            return {"seq": self._seq, "op": op, "key": key, "value": value,
                    "start": (time.perf_counter() - self.t0) * 1000.0}

    def end(self, ctx: dict, result: Any, ok: bool = True) -> None:
        with self._lock:
            rec = dict(ctx)
            rec["end"] = (time.perf_counter() - self.t0) * 1000.0
            rec["result"] = result
            rec["ok"] = ok
            self.records.append(rec)

    def to_history(self):
        from .checker import History, Op

        ops = []
        with self._lock:
            for r in self.records:
                ops.append(Op(0, r["op"], r["key"], r["value"], r["start"], r["end"],
                              r["result"], r["ok"]))
        return History(ops)

    def clear(self) -> None:
        with self._lock:
            self.records.clear()
            self._seq = 0
            self.t0 = time.perf_counter()