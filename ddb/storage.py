"""持久化层：全集群共用一个 SQLite 文件，每节点一张日志表。

为什么用 SQLite 落盘而不是 pickle/append-only 文件？
  1) 破坏实验要 kill -9 节点。SQLite 的 WAL + `PRAGMA synchronous=FULL` 保证
     每次 commit() 返回后数据已落盘，直接断电/杀进程不会丢已提交的日志；
  2) 每节点一张表（log_<node>），崩溃恢复时只读自己那一段，互不干扰；
  3) 单文件便于复制/归档进 evidence/。

`Storage` 不做任何协议逻辑，只负责：追加 / 读取 / 截断日志、读写元数据、
以及状态机快照。Raft 层（raftlog.py）在其上实现"持久化后才回应"的语义。
"""

from __future__ import annotations

import json
import sqlite3
import threading
from pathlib import Path
from typing import Any

_SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    node   TEXT NOT NULL,
    key    TEXT NOT NULL,
    value  TEXT NOT NULL,
    PRIMARY KEY (node, key)
);
CREATE TABLE IF NOT EXISTS kv (
    node   TEXT NOT NULL,
    key    TEXT NOT NULL,
    value  TEXT,
    PRIMARY KEY (node, key)
);
"""


class Storage:
    """多节点共享一个数据库文件的存储后端，线程安全。"""

    def __init__(self, path: str | Path, node_id: str, sync: bool = True):
        self.path = str(path)
        self.node_id = node_id
        self._lock = threading.RLock()
        # check_same_thread=False：Raft 节点在多个线程里访问同一连接，用 _lock 串行化
        self._conn = sqlite3.connect(self.path, check_same_thread=False, timeout=30.0)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute(
            "PRAGMA synchronous=" + ("FULL" if sync else "OFF")
        )  # FULL：commit 返回即落盘
        self._conn.executescript(_SCHEMA)
        # 每节点一张日志表：log_<node>。表名来自拓扑配置，不含用户输入。
        self._log_table = f"log_{node_id}"
        self._conn.execute(
            f"CREATE TABLE IF NOT EXISTS {self._log_table} ("
            " idx INTEGER PRIMARY KEY, term INTEGER NOT NULL, cmd TEXT NOT NULL)"
        )
        self._conn.commit()

    # ------------------------------------------------------------------ 日志
    def last_log_index(self) -> int:
        with self._lock:
            row = self._conn.execute(
                f"SELECT MAX(idx) FROM {self._log_table}"
            ).fetchone()
        return int(row[0]) if row and row[0] is not None else 0

    def append_entries(self, entries: list[tuple[int, int, str]]) -> None:
        """追加若干条日志，单事务提交。

        参数顺序为 **(index, term, cmd)**——日志以 index 为主键，这样调用方
        可以直接按日志顺序传进来；Raft 层的 LogEntry 是 (term, index, cmd)，
        适配在 RaftLog.append() 里完成。
        """
        if not entries:
            return
        with self._lock:
            self._conn.executemany(
                f"INSERT OR REPLACE INTO {self._log_table} (idx, term, cmd) VALUES (?,?,?)",
                entries,
            )
            self._conn.commit()

    def entry(self, index: int) -> tuple[int, str] | None:
        with self._lock:
            row = self._conn.execute(
                f"SELECT term, cmd FROM {self._log_table} WHERE idx=?", (index,)
            ).fetchone()
        return (int(row[0]), row[1]) if row else None

    def entries_from(self, start: int, limit: int = 1000) -> list[tuple[int, int, str]]:
        with self._lock:
            rows = self._conn.execute(
                f"SELECT idx, term, cmd FROM {self._log_table} WHERE idx>=? "
                f"ORDER BY idx LIMIT ?",
                (start, limit),
            ).fetchall()
        return [(int(r[0]), int(r[1]), r[2]) for r in rows]

    def truncate_from(self, index: int) -> None:
        """删除 idx >= index 的全部条目（Raft 冲突覆盖）。"""
        with self._lock:
            self._conn.execute(f"DELETE FROM {self._log_table} WHERE idx>=?", (index,))
            self._conn.commit()

    def log_snapshot_raw(self) -> list[tuple[int, int, str]]:
        with self._lock:
            rows = self._conn.execute(
                f"SELECT idx, term, cmd FROM {self._log_table} ORDER BY idx"
            ).fetchall()
        return [(int(r[0]), int(r[1]), r[2]) for r in rows]

    def truncate_compacted(self, last_index: int, last_term: int) -> None:
        """日志压缩：删除已被快照覆盖的条目，避免磁盘无限增长。"""
        with self._lock:
            self._conn.execute(f"DELETE FROM {self._log_table} WHERE idx<=?", (last_index,))
            self._conn.executemany(
                "INSERT OR REPLACE INTO meta (node, key, value) VALUES (?,?,?)",
                [
                    (self.node_id, "snapshot_last_index", json.dumps(last_index)),
                    (self.node_id, "snapshot_last_term", json.dumps(last_term)),
                ],
            )
            self._conn.commit()

    # ------------------------------------------------------------------ 元数据
    def set_meta(self, key: str, value: Any) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT OR REPLACE INTO meta (node, key, value) VALUES (?,?,?)",
                (self.node_id, key, json.dumps(value, ensure_ascii=False)),
            )
            self._conn.commit()

    def set_meta_many(self, items: dict[str, Any]) -> None:
        with self._lock:
            self._conn.executemany(
                "INSERT OR REPLACE INTO meta (node, key, value) VALUES (?,?,?)",
                [(self.node_id, k, json.dumps(v, ensure_ascii=False)) for k, v in items.items()],
            )
            self._conn.commit()

    def get_meta(self, key: str, default: Any = None) -> Any:
        with self._lock:
            row = self._conn.execute(
                "SELECT value FROM meta WHERE node=? AND key=?", (self.node_id, key)
            ).fetchone()
        return json.loads(row[0]) if row else default

    # ------------------------------------------------------------------ 状态机
    def kv_put(self, key: str, value: str | None) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT OR REPLACE INTO kv (node, key, value) VALUES (?,?,?)",
                (self.node_id, key, value),
            )

    def kv_delete(self, key: str) -> None:
        with self._lock:
            self._conn.execute(
                "DELETE FROM kv WHERE node=? AND key=?", (self.node_id, key)
            )

    def kv_get(self, key: str) -> str | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT value FROM kv WHERE node=? AND key=?", (self.node_id, key)
            ).fetchone()
        return row[0] if row else None

    def kv_put_many(self, items: list[tuple[str, str | None]]) -> None:
        """单事务批量写（再分片导入 / 目录更新）。value 为 None 表示删除。"""
        with self._lock:
            for key, value in items:
                if value is None:
                    self._conn.execute(
                        "DELETE FROM kv WHERE node=? AND key=?", (self.node_id, key))
                else:
                    self._conn.execute(
                        "INSERT OR REPLACE INTO kv (node, key, value) VALUES (?,?,?)",
                        (self.node_id, key, value))

    def kv_all(self) -> dict[str, str]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT key, value FROM kv WHERE node=? AND value IS NOT NULL",
                (self.node_id,),
            ).fetchall()
        return {r[0]: r[1] for r in rows}

    def kv_fingerprint(self) -> tuple[int, int]:
        """状态机指纹 (行数, 内容哈希)，用于副本一致性比对。"""
        import hashlib

        with self._lock:
            rows = self._conn.execute(
                "SELECT key, value FROM kv WHERE node=? AND value IS NOT NULL ORDER BY key",
                (self.node_id,),
            ).fetchall()
        h = hashlib.sha256()
        for k, v in rows:
            h.update(k.encode())
            h.update(b"\x00")
            h.update(v.encode())
        return len(rows), int(h.hexdigest()[:16], 16)

    def commit(self) -> None:
        with self._lock:
            self._conn.commit()

    def close(self) -> None:
        with self._lock:
            try:
                self._conn.commit()
                self._conn.close()
            except Exception:
                pass