"""Raft 日志：内存索引 + 持久化落盘。

日志条目（LogEntry）是 Raft 最小复制单元：
    term   产生该条目的 Leader 任期（用于选举限制 / 冲突判定）
    index  全局单调位置，1 起
    cmd    状态机命令，JSON 字符串；这里只有 PUT / DEL / NOOP 三种
    commit 仅内存字段：<= commit_index 的条目可被状态机应用

**跨任期提交规则**（本文件最关键的判断）
    Leader 只有在提交了一个**当前任期**的条目之后，才能顺带提交之前的旧任期条目。
    Raft 论文 §5.4.2：旧任期条目即使被多数派复制，也不能只看副本计数就提交——
    因为可能出现"已经被新 Leader 覆盖、但事先被多数派复制的旧任期条目"。
    `advance_commit()` 里的 `entry.term != self.current_term: break` 就是这条规则。
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from typing import Iterable

from .storage import Storage


@dataclass
class LogEntry:
    term: int
    index: int
    cmd: str
    commit: bool = False

    def command(self) -> dict:
        return json.loads(self.cmd)

    def to_json(self) -> dict:
        return {"term": self.term, "index": self.index, "cmd": json.loads(self.cmd)}


class RaftLog:
    """一个节点的日志。内存列表便于随机访问，写操作同步落到 Storage。"""

    def __init__(self, storage: Storage, snapshot_last_index: int = 0,
                 snapshot_last_term: int = 0, snapshot_data: dict | None = None):
        self.storage = storage
        raw = storage.log_snapshot_raw()
        self.snapshot_last_index = snapshot_last_index
        self.snapshot_last_term = snapshot_last_term
        # 快照包含的条目不再留在内存日志里（日志压缩的等价效果）
        self.entries: list[LogEntry] = [
            LogEntry(term=t, index=i, cmd=c) for i, t, c in raw if i > snapshot_last_index
        ]
        self.commit_index = snapshot_last_index
        self.applied_index = snapshot_last_index
        if snapshot_data is not None:
            self._apply_snapshot(snapshot_data)

    # ------------------------------------------------------------ 基本属性
    @property
    def first_index(self) -> int:
        return self.snapshot_last_index + 1

    @property
    def last_index(self) -> int:
        return self.entries[-1].index if self.entries else self.snapshot_last_index

    @property
    def last_term(self) -> int:
        return self.entries[-1].term if self.entries else self.snapshot_last_term

    def __len__(self) -> int:
        return self.last_index

    def _pos(self, index: int) -> int:
        return index - self.first_index

    # ------------------------------------------------------------ 读
    def get(self, index: int) -> LogEntry | None:
        if index <= self.snapshot_last_index:
            return None
        p = self._pos(index)
        if 0 <= p < len(self.entries):
            return self.entries[p]
        return None

    def term_at(self, index: int) -> int | None:
        if index == self.snapshot_last_index:
            return self.snapshot_last_term
        if index == 0:
            return 0
        e = self.get(index)
        return e.term if e else None

    def slice(self, start: int, end: int | None = None, limit: int = 1000) -> list[LogEntry]:
        end = self.last_index + 1 if end is None else end
        out = []
        for i in range(start, min(end, start + limit)):
            e = self.get(i)
            if e is None:
                break
            out.append(e)
        return out

    def all_entries(self) -> list[LogEntry]:
        return list(self.entries)

    # ------------------------------------------------------------ 写
    def append(self, entries: Iterable[tuple[int, int, str]]) -> None:
        """追加 (term, index, cmd) 序列；先落盘再进内存。

        调用方（Follower 处理 AppendEntries）保证 index 连续且紧接当前日志尾部。
        """
        staged: list[tuple[int, int, str]] = []
        for term, index, cmd in entries:
            if index != self.last_index + 1:
                raise ValueError(f"日志不连续：期望 {self.last_index + 1}，实际 {index}")
            self.entries.append(LogEntry(term, index, cmd))
            staged.append((index, term, cmd))
        self.storage.append_entries(staged)

    def append_command(self, term: int, cmd: dict) -> LogEntry:
        index = self.last_index + 1
        self.append([(term, index, json.dumps(cmd, ensure_ascii=False))])
        return self.entries[-1]

    def truncate_from(self, index: int) -> list[LogEntry]:
        """删除 index 及其后的条目（与新 Leader 冲突时），返回被删除的条目。"""
        if index > self.last_index:
            return []
        p = self._pos(index)
        removed = self.entries[p:] if p >= 0 else []
        self.entries = self.entries[:p] if p >= 0 else []
        self.storage.truncate_from(index)
        self.commit_index = min(self.commit_index, index - 1)
        self.applied_index = min(self.applied_index, self.commit_index)
        return removed

    # ------------------------------------------------------------ 提交
    def advance_commit(self, current_term: int, match_indices: list[int],
                       majority: int) -> bool:
        """Leader 侧：根据各 Follower 的 matchIndex 推进 commit_index。

        规则：从后往前找第一个被多数派复制的 N，且 entries[N].term == current_term，
        则 commit_index = N（并顺带提交 N 之前的旧任期条目）。
        若该条目的 term 不是当前任期 -> break，不允许仅凭副本计数提交旧任期条目。
        返回 commit_index 是否前进。
        """
        for n in range(self.last_index, self.commit_index, -1):
            e = self.get(n)
            if e is None:
                continue
            if e.term != current_term:
                break                      # ← 跨任期提交规则
            matched = sum(1 for m in match_indices if m >= n)
            if matched + 1 >= majority:     # +1：Leader 自己
                self.commit_index = n
                return True
        return False

    def commit_up_to(self, index: int) -> None:
        """Follower 侧：Leader 在 AppendEntries 里告知的 leaderCommit。"""
        self.commit_index = max(self.commit_index, min(index, self.last_index))

    # ------------------------------------------------------------ 快照
    def compact_to(self, index: int) -> None:
        """把 <= index 的条目折叠进快照，腾出内存与磁盘（日志压缩）。

        注意：受快照保护的条目从**内存日志**移除，快照本身由 Storage 的 kv 表承载；
        磁盘上的日志表保留（便于事后取证与 evidence 核对），只是不再参与复制。
        """
        e = self.get(index)
        if e is None:
            return
        self.snapshot_last_index = index
        self.snapshot_last_term = e.term
        self.entries = [x for x in self.entries if x.index > index]
        self.storage.truncate_compacted(self.snapshot_last_index, self.snapshot_last_term)

    def _apply_snapshot(self, data: dict) -> None:
        for k, v in data.items():
            self.storage.kv_put(k, v)
        self.storage.commit()

    # ------------------------------------------------------------ 一致性自检
    def check_prefix(self, other: "RaftLog") -> bool:
        """日志匹配性质的自检：同一 index 同一 term 的两段日志，其前缀完全一致。"""
        for e in self.entries:
            o = other.get(e.index)
            if o is not None and o.term == e.term and o.cmd != e.cmd:
                return False
        return True


@dataclass
class ReplicationState:
    """Leader 视角下每个 Follower 的复制进度（仅内存，重启后由心跳重新收敛）。"""

    next_index: int
    match_index: int = 0
    last_ack: float = 0.0          # 最近一次成功 AppendEntries 的时刻（单调时钟）
    in_flight: bool = field(default=False)