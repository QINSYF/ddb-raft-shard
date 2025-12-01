"""存储节点：一个复制组内**一个副本**上的 SQL 状态机。

每个数据组（Raft group）承载一个分片，组内每个副本持有一份独立的
RaftNode + Storage。副本的状态机只做两件事：

    apply(entry)   把已提交的日志条目应用到本地键值空间（唯一改变数据的地方）
    kv_items()     把键值空间暴露给执行引擎，做"本地扫描 + 谓词下推"

状态机必须**确定性**：同一份日志在任何副本上按同一顺序 apply，得到完全相同的
键值空间。因此 apply 里不读时钟、不用随机数、不读外部状态——
`fingerprint()` 用它对各副本做逐字节比对（E2 的一致性判据）。

写入命令与乐观并发控制：
    PUT_ROWS   rows=[[key, value], ...]   覆盖写（INSERT 用）
    CAS_ROWS   rows / keys + expect=[[key, hash], ...]
               先比对每行当前值的哈希，全部一致才生效；否则整条提案作废（返回 conflict）。
               这保证 UPDATE/DELETE 不会覆盖"读取之后被其他人改过"的行，
               相邻两行之间的更新因此不会互相丢失（对应 4.6 节的写偏差相关对拍）。
"""

from __future__ import annotations

import json
import threading
from typing import Any

from .executor import row_hash
from .raftlog import LogEntry
from .raftnode import RaftNode
from .shard import stat_key
from .storage import Storage
from .transport import Transport


class KVStateMachine:
    """Raft 状态机：只理解 5 种命令。"""

    def __init__(self, node_id: str, group: str, storage: Storage, schemas: Any):
        self.node_id = node_id
        self.group = group
        self.storage = storage
        self.schemas = schemas
        self.applied = 0
        self.conflicts = 0
        self._lock = threading.Lock()

    # ------------------------------------------------------------ 应用
    def apply(self, entry: LogEntry) -> dict:
        cmd = entry.command()
        op = cmd.get("op")
        result: dict = {"applied": True}
        with self._lock:
            if op in ("PUT_ROWS", "CAS_ROWS", "DEL_ROWS"):
                expect = cmd.get("cas") or []
                for key, want in expect:
                    if row_hash(self.storage.kv_get(key)) != want:
                        self.conflicts += 1
                        return {"conflict": True, "applied": False}
                table = cmd["table"]
                for key, value in cmd.get("rows", []):
                    existed = self.storage.kv_get(key) is not None
                    self.storage.kv_put(key, value)
                    self._bump_stat(table, 0 if existed else 1)
                for key in cmd.get("keys", []):
                    if self.storage.kv_get(key) is not None:
                        self.storage.kv_delete(key)
                        self._bump_stat(table, -1)
            elif op == "CATALOG":
                for key, value in cmd["items"]:
                    if value is None:
                        self.storage.kv_delete(key)
                    else:
                        self.storage.kv_put(key, value)
            elif op == "IMPORT":
                for key, value in cmd["rows"]:
                    self.storage.kv_put(key, value)
                self.storage.kv_put(stat_key(cmd["table"]),
                                    json.dumps({"rows": cmd["rows_count"]}))
            elif op == "PURGE":
                # 再分片：清空本副本上某张表的数据（迁移源）
                prefix = f"r:{cmd['table']}:"
                for k in [k for k in self.storage.kv_all() if k.startswith(prefix)]:
                    self.storage.kv_delete(k)
                self.storage.kv_put(stat_key(cmd["table"]), json.dumps({"rows": 0}))
            elif op == "NOOP":
                pass
            else:                                   # pragma: no cover
                raise ValueError(f"unknown command op={op}")
            self.storage.commit()
            self.applied += 1
        return result

    def _bump_stat(self, table: str, delta: int) -> None:
        """分片本地行数计数：等价于 MySQL 的分片行数统计，供代价模型与倾斜度量。"""
        if delta == 0:
            return
        raw = self.storage.kv_get(stat_key(table))
        rows = json.loads(raw)["rows"] if raw else 0
        self.storage.kv_put(stat_key(table), json.dumps({"rows": rows + delta}))

    # ------------------------------------------------------------ 读
    def kv_items(self) -> dict[str, str]:
        return self.storage.kv_all()

    def get(self, key: str) -> str | None:
        return self.storage.kv_get(key)

    def fingerprint(self) -> tuple[int, int]:
        return self.storage.kv_fingerprint()

    def rows_of(self, table: str) -> int:
        raw = self.storage.kv_get(stat_key(table))
        return json.loads(raw)["rows"] if raw else 0


class StorageNode:
    """一个副本 = 一个 RaftNode + 一个状态机。"""

    def __init__(self, node_id: str, group: str, peers: list[str], transport: Transport,
                 storage: Storage, schemas, **raft_opts):
        self.id = node_id
        self.group = group
        self.storage = storage
        self.sm = KVStateMachine(node_id, group, storage, schemas)
        self.raft = RaftNode(node_id, group, peers, transport, storage,
                             on_apply=self.sm.apply, **raft_opts)

    def start(self) -> None:
        self.raft.start()

    def stop(self) -> None:
        self.raft.stop()

    def crash(self) -> None:
        self.raft.crash()

    def restart(self) -> None:
        self.raft.restart()

    @property
    def role(self) -> str:
        return self.raft.role

    def is_leader(self) -> bool:
        return self.raft.role == "Leader"

    def propose(self, cmd: dict, timeout: float = 5.0) -> dict:
        return self.raft.propose(cmd, timeout)