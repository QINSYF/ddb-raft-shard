"""Raft 节点：选主、日志复制、提交推进、线性一致读、持久化与恢复。

一个 RaftNode 对应"一个复制组里的一份副本"。每个节点是一个**线程**（inbox 消费循环 +
心跳定时器），节点之间只通过 Transport 的消息交互，不共享任何内存状态。

角色状态机
    Follower --超时未收到心跳--> Candidate --获得多数票--> Leader
    Candidate --发现更高任期--> Follower
    Leader --发现更高任期或是少数派--> Follower（退化为不可写）

线性一致读（ReadIndex，Raft 论文 §8）
    1. Leader 记录当前 commit_index = read_index；
    2. 向多数派发一次空心跳，确认自己仍是 Leader（避免过期 Leader 读到旧数据）；
    3. 等待 applied_index >= read_index 后本地读。
    `check_lease()` 是租约读优化路径，也是"时钟偏移导致租约读返回旧值"的实验入口。

关键边界
    * 每个节点是单线程事件循环，状态修改都在 `self._lock` 下完成；代价是吞吐限。
    * 选举超时为 [election_timeout, 2*election_timeout) 的均匀随机值，每次重试重新采样。
    * 崩溃恢复依靠持久化的 (current_term, voted_for, log)；重启后以 Follower 身份加入。
"""

from __future__ import annotations

import json
import os
import random
import threading
import time
import uuid
from dataclasses import dataclass, field
from typing import Any

from .raftlog import LogEntry, RaftLog, ReplicationState
from .storage import Storage
from .transport import Message, Transport

FOLLOWER = "Follower"
CANDIDATE = "Candidate"
LEADER = "Leader"


@dataclass
class PendingProposal:
    """Leader 上等待提交的写请求。"""

    index: int
    term: int
    event: threading.Event = field(default_factory=threading.Event)
    result: Any = None


@dataclass
class NodeMetrics:
    elections_started: int = 0
    elections_won: int = 0
    append_sent: int = 0
    append_recv: int = 0
    next_index_backtracks: int = 0
    read_index_served: int = 0
    lease_read_served: int = 0
    read_rejected: int = 0
    applied_entries: int = 0
    log_truncations: int = 0

    def as_dict(self) -> dict:
        return dict(self.__dict__)


class RaftNode:
    """一个复制组的单个副本。"""

    def __init__(self, node_id: str, group: str, peers: list[str], transport: Transport,
                 storage: Storage, *, election_timeout_ms: float = 300.0,
                 heartbeat_interval_ms: float = 60.0, seed: int = 20261026,
                 on_apply=None, default_lease_ms: float = 120.0):
        self.id = node_id
        self.group = group
        # peers = 除自己以外的成员；因此 "总成员数" = len(self.peers) + 1
        self.peers = [p for p in peers if p != node_id]
        self.group_size = len(peers) if node_id in peers else len(peers) + 1
        self.majority = self.group_size // 2 + 1
        self.transport = transport
        self.storage = storage
        self.election_timeout_ms = election_timeout_ms
        self.heartbeat_interval_ms = heartbeat_interval_ms
        self.default_lease_ms = default_lease_ms
        self.rng = random.Random(f"{seed}:{node_id}")
        self.on_apply = on_apply            # 状态机应用回调 fn(entry) -> result

        # ---- 持久化状态 ----
        self.current_term: int = storage.get_meta("current_term", 0)
        self.voted_for: str | None = storage.get_meta("voted_for", None)
        snap_idx = storage.get_meta("snapshot_last_index", 0)
        snap_term = storage.get_meta("snapshot_last_term", 0)
        self.log = RaftLog(storage, snap_idx, snap_term)

        # ---- 易失状态 ----
        self.role = FOLLOWER
        self.leader_id: str | None = None
        self.votes: set[str] = set()
        self.replication: dict[str, ReplicationState] = {}
        self.pending: dict[int, PendingProposal] = {}
        self.commit_index = self.log.commit_index
        self.last_heartbeat_recv = time.monotonic()
        self.leader_elected_at = 0.0
        self.lease_until_wall: float = 0.0     # Leader 租约到期（墙钟毫秒）
        self.lease_confirmed: bool = False     # 上一轮心跳是否已被多数派确认
        self.lease_round_start: float = 0.0    # 本轮租约心跳发出时刻
        self.election_deadline = time.monotonic() + self._new_timeout()
        self.metrics = NodeMetrics()
        self.isolated = False                   # 最近一次选举判定"凑不齐多数派"（由 start_election 维护）
        self.t0 = time.monotonic()
        self.commit_trace: list[dict] = []     # 提交索引推进轨迹（取证用）
        self.vote_trace: list[dict] = []       # 旧任期条目被多数派复制时的观测点
        self.crash_history: list[str] = []

        # ---- 线程 ----
        self.inbox = transport.register(node_id)
        self._lock = threading.RLock()
        self._stopped = threading.Event()
        self._thread = threading.Thread(target=self._loop, name=f"raft-{node_id}", daemon=True)
        self._hb_thread = threading.Thread(target=self._heartbeat_loop,
                                           name=f"hb-{node_id}", daemon=True)

    # ================================================================== 生命周期
    def start(self) -> None:
        self._thread.start()
        self._hb_thread.start()

    def stop(self) -> None:
        self._stopped.set()
        self.inbox.close()

    def crash(self) -> None:
        """模拟 kill -9：立刻停止处理消息，不写盘、不清理，在途写请求全部判失败。"""
        self._stopped.set()
        self.inbox.close()
        with self._lock:
            self.crash_history.append(
                f"{time.strftime('%H:%M:%S')} crashed role={self.role} "
                f"term={self.current_term} commit={self.commit_index} "
                f"log_last={self.log.last_index}")
            for p in self.pending.values():
                p.result = {"ok": False, "error": "leader crashed", "unavailable": True}
                p.event.set()
            self.pending.clear()

    @property
    def crashed(self) -> bool:
        return self._stopped.is_set()

    def restart(self, election_timeout_ms: float | None = None) -> None:
        """模拟重启：从 Storage 恢复任期/投票/日志，以 Follower 身份重新加入。

        数据直接从同一个 Storage 句柄读取（进程内模拟，相当于机器重启后重新打开
        数据文件）；Raft 状态（任期、投票、日志）都已在 Storage 里持久化，
        因此恢复后不会出现"重启后在同一任期重复投票"的问题。
        """
        if election_timeout_ms is not None:
            self.election_timeout_ms = election_timeout_ms
        self._stopped = threading.Event()
        self.inbox.reopen()
        with self._lock:
            self.current_term = self.storage.get_meta("current_term", self.current_term)
            self.voted_for = self.storage.get_meta("voted_for", self.voted_for)
            self.log.commit_index = self.storage.get_meta("applied_index",
                                                          self.log.commit_index)
            self.role = FOLLOWER
            self.leader_id = None
            self.votes.clear()
            self.replication.clear()
            self.last_heartbeat_recv = time.monotonic()
            self.election_deadline = time.monotonic() + self._new_timeout()
        self._thread = threading.Thread(target=self._loop, name=f"raft-{self.id}", daemon=True)
        self._hb_thread = threading.Thread(target=self._heartbeat_loop,
                                           name=f"hb-{self.id}", daemon=True)
        self._thread.start()
        self._hb_thread.start()

    # ================================================================== 时钟
    def now_wall_ms(self) -> float:
        return time.time() * 1000.0 + self.transport.clock_skew(self.id)

    def _new_timeout(self) -> float:
        """选举超时随机化：[T, 2T) 均匀分布，单位为秒。"""
        return self.rng.uniform(self.election_timeout_ms, self.election_timeout_ms * 2) / 1000.0

    # ================================================================== 主循环
    def _loop(self) -> None:
        while not self._stopped.is_set():
            msg = self.inbox.get(timeout=0.005)
            try:
                with self._lock:              # 同一临界区：处理消息 + 检查超时
                    if msg is not None:
                        self.handle(msg)
                    self._maybe_advance_election()
            except Exception as exc:          # 异常不得杀死节点线程
                self._trace("error", f"loop step failed: {exc!r}")

    def _heartbeat_loop(self) -> None:
        while not self._stopped.is_set():
            time.sleep(self.heartbeat_interval_ms / 1000.0)
            with self._lock:
                if self.role == LEADER and not self._stopped.is_set():
                    self.broadcast_append_entries()

    def _maybe_advance_election(self) -> None:
        if self.role == LEADER:
            return
        if time.monotonic() >= self.election_deadline:
            self.start_election()

    # ================================================================== RPC 分发
    def handle(self, msg: Message) -> None:
        """处理一条消息。

        `term` 的语义（容易出错，单独说明）：
          * 请求（RequestVote / AppendEntries）：`term` = 发送方（候选人/Leader）的任期；
          * 应答（*Reply）：`term` = **接收方（即本节点）的任期快照** + `success`。
            应答的 term 用来看"我这票是否还对应当前任期"，
            因此应答永远不会因为 term 比较而被误判降级。
        统一规则：收到请求 term 更高 -> 让位；更低 -> 回一个"我任期更高"的空应答。
        """
        body = msg.body
        if msg.rpc.endswith("Reply"):
            # 应答只在"发起方任期未变"时仍有意义：若本节点已升任期（例如刚参与过
            # 新一轮选举），旧应答必须丢弃；若应答方任期更高，本节点应让位。
            reply_term = body.get("term")
            if reply_term is not None and reply_term > self.current_term:
                self.become_follower(reply_term)
                return
            if msg.rpc == "RequestVoteReply":
                self.on_vote_reply(msg)
            else:
                self.on_append_reply(msg)
            return
        request_term = body["term"]
        if request_term > self.current_term:
            new_leader = body["from"] if msg.rpc == "AppendEntries" else None
            self.become_follower(request_term, leader=new_leader)
        elif request_term < self.current_term:
            self._reply(msg, {"success": False})
            return
        # 同任期：直接交给处理函数。注意这里**不能**再调用 become_follower——
        # 那会重置 election_deadline，使刚进入 Candidate 的节点立刻再次发起选举。
        if msg.rpc == "RequestVote":
            self.on_request_vote(msg)
        elif msg.rpc == "AppendEntries":
            self.on_append_entries(msg)

    def _reply(self, req: Message, body: dict) -> None:
        """构造应答：`term` 记录**请求到达时本节点的任期**，`success` 表示是否同意。

        应答方任期更高（导致对方需要让位）的情形由 `success=False` + 请求方
        在收到应答后对比 `self.current_term` 自行处理：请求方一旦发现自己的任期
        已变（例如刚刚让位），本轮选举自然作废。
        """
        body["from"] = self.id
        body["term"] = req.body["term"]          # 以请求方任期回送，便于其校验
        body["voter_term"] = self.current_term   # 我当前的任期（诊断用）
        # 在**锁外**发送：Transport.send 内部要争用 transport 锁与随机数锁，
        # 持锁调用会把"本节点状态临界区"和"传输层"绑在一起，跨节点全连接时互相阻塞。
        # RLock 的全部持有者都是本线程（调用链都在 _lock 内），因此整体释放/恢复即可。
        depth = 0
        while self._lock._is_owned():            # 记录重入层数
            self._lock.release()
            depth += 1
        try:
            self.transport.send(self.id, req.src, f"{req.rpc}Reply", body)
        finally:
            for _ in range(depth):
                self._lock.acquire()

    # ================================================================== 选举
    def become_follower(self, term: int, leader: str | None = None) -> None:
        """切换为 Follower。

        只有 term **严格增大** 时才重置 voted_for（新任期可以重新投票）；
        同一任期内从 Candidate 降为 Follower（例如发现同任期已有 Leader）时
        **必须保留已投出的票**，否则会在同一任期里投两票，可能选出两个 Leader。
        """
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
            self.storage.set_meta_many({"current_term": term, "voted_for": None})
        if self.role != FOLLOWER:
            self._trace("role", f"{self.role} -> Follower term={self.current_term}")
        self.role = FOLLOWER
        if leader:
            self.leader_id = leader
        self.votes.clear()
        self.replication.clear()
        self.lease_until_wall = 0.0
        self.lease_confirmed = False
        self.election_deadline = time.monotonic() + self._new_timeout()
        for p in list(self.pending.values()):
            p.result = {"ok": False, "error": "leadership lost", "unavailable": True}
            p.event.set()
        self.pending.clear()

    def start_election(self) -> None:
        """进入 Candidate：自增任期、**先持久化** voting，再并行拉票。

        注意：本方法由 `_loop` 在持有 self._lock 的临界区内调用，内部不再重复加锁。
        """
        self.role = CANDIDATE
        self.current_term += 1
        self.voted_for = self.id
        self.storage.set_meta_many(
            {"current_term": self.current_term, "voted_for": self.id})
        self.votes = {self.id}
        self.election_deadline = time.monotonic() + self._new_timeout()
        self.metrics.elections_started += 1
        self._trace("election", f"start election term={self.current_term} "
                                f"last={self.log.last_index}/{self.log.last_term}")
        # 只有"确实联系得上的同伴"才能计入多数派：分区/崩溃的节点不投票，
        # 候选人必须真的收集到 majority 张票（含自己的一票）才能当选。
        # 只有"确实联系得上的同伴"才能计入多数派：崩溃或**被分区隔断**的节点
        # 都收不到我的拉票，必须排除，否则少数派一侧的旧 Leader 会误以为能当选。
        reach = getattr(self.transport, "reachable", None)
        if reach is not None:
            live_peers = [p for p in self.peers if reach(self.id, p)]
        else:
            live_peers = [p for p in self.peers if not self.transport.node_down(p)]
        self._live_peer_count = len(live_peers)
        if len(self.votes) + len(live_peers) < self.majority:
            # 连理论上的多数派都凑不出来（如 5 节点中已宕 3 个）：不发起投票，
            # 保持 Candidate 但不可能当选；写请求会被拒绝（CAP 中牺牲 A）。
            self.isolated = True
            self._trace("election", f"cannot reach majority (self+{len(live_peers)} "
                                    f"< {self.majority}), stay candidate")
            return
        self.isolated = False
        args = {
            "from": self.id, "term": self.current_term,
            "last_index": self.log.last_index, "last_term": self.log.last_term,
            "election_id": uuid.uuid4().hex[:8],
        }
        for p in live_peers:
            self.transport.send(self.id, p, "RequestVote", dict(args))
        if not live_peers and len(self.votes) >= self.majority:   # 单节点组
            self.become_leader()

    def on_request_vote(self, msg: Message) -> None:
        body = msg.body
        with self._lock:
            if self.role == LEADER:
                self._reply(msg, {"success": False, "reason": "is_leader"})
                return
            grant = False
            if self.voted_for in (None, body["from"]):
                # 选举限制：候选人日志至少与自己"一样新"（先比 term，再比 index）
                if (body["last_term"], body["last_index"]) >= (self.log.last_term,
                                                               self.log.last_index):
                    grant = True
            if grant:
                self.voted_for = body["from"]
                self.storage.set_meta("voted_for", self.voted_for)
                self.election_deadline = time.monotonic() + self._new_timeout()
                self._trace("vote", f"grant {body['from']} term={self.current_term}")
            self._reply(msg, {"success": grant, "election_id": body.get("election_id")})

    def on_vote_reply(self, msg: Message) -> None:
        body = msg.body
        with self._lock:
            # body["term"] 是应答方任期；只有当它仍等于本候选人任期时，这票才有效
            if self.role != CANDIDATE or body["term"] != self.current_term:
                return
            if not body.get("success"):
                return
            self.votes.add(body["from"])
            if len(self.votes) >= self.majority:
                self.become_leader()
            return

    def become_leader(self) -> None:
        """当选：初始化 nextIndex/matchIndex，追加 NOOP 以推动旧任期条目提交。"""
        self.role = LEADER
        self.leader_id = self.id
        self.isolated = False
        self.metrics.elections_won += 1
        now = time.monotonic()
        self.leader_elected_at = now
        for p in self.peers:
            self.replication[p] = ReplicationState(next_index=self.log.last_index + 1,
                                                   match_index=0, last_ack=now)
        self._trace("leader", f"elected Leader term={self.current_term} "
                              f"log={self.log.last_index}")
        # NOOP：使新 Leader 能在当前任期提交一条条目，从而安全顺带提交旧任期条目
        self.log.append_command(self.current_term, {"op": "NOOP"})
        if self.peers:
            self.broadcast_append_entries()
        else:
            # 单副本组：自己就是多数派，直接推进提交（多副本组要等 AppendEntries 应答）
            self._advance_commit()

    # ================================================================== 日志复制
    def _build_append(self, peer: str, heartbeat: bool = False) -> dict:
        rep = self.replication[peer]
        prev_index = rep.next_index - 1
        prev_term = self.log.term_at(prev_index) or 0
        entries = [] if heartbeat else [e.to_json() for e in
                                        self.log.slice(rep.next_index, limit=64)]
        return {
            "from": self.id, "term": self.current_term,
            "prev_index": prev_index, "prev_term": prev_term,
            "entries": entries,
            "leader_commit": self.commit_index,
            "leader_lease_ms": self.default_lease_ms,
        }

    def broadcast_append_entries(self, heartbeat: bool = False) -> None:
        if self.role != LEADER:
            return
        # 每轮心跳都是一次新的"租约申请"：先把确认标志清掉，收到多数派应答后
        # 才在 _maybe_end_lease_round() 里重新置位。这样一旦 Follower 失联，
        # lease_confirmed 会在半次心跳内（<= 60 ms）失效，而不是被旧租约掩盖。
        self.lease_round_start = time.monotonic()
        self.lease_confirmed = False
        for p in self.peers:
            self.metrics.append_sent += 1
            self.transport.send(self.id, p, "AppendEntries", self._build_append(p, heartbeat))

    def on_append_entries(self, msg: Message) -> None:
        body = msg.body
        with self._lock:
            self.metrics.append_recv += 1
            self.leader_id = body["from"]
            # 在任 Leader 的心跳无论日志是否匹配，都重置选举计时器
            self.election_deadline = time.monotonic() + self._new_timeout()
            self.last_heartbeat_recv = time.monotonic()
            # ---- 一致性检查 prevLogIndex / prevLogTerm ----
            prev_index, prev_term = body["prev_index"], body["prev_term"]
            if prev_index > self.log.last_index or self.log.term_at(prev_index) != prev_term:
                self._reply(msg, {"success": False, "match": 0,
                                  "next_hint": min(self.log.last_index + 1, prev_index)})
                return
            # ---- 覆盖冲突条目 ----
            appended = []
            for ent in body["entries"]:
                idx = ent["index"]
                existing = self.log.get(idx)
                if existing is not None and existing.term == ent["term"]:
                    continue                          # 相同条目已存在
                if existing is not None and existing.term != ent["term"]:
                    removed = self.log.truncate_from(idx)
                    if removed:
                        self.metrics.log_truncations += 1
                        self._trace("truncate", f"drop {len(removed)} entries from {idx}")
                appended.append((ent["term"], ent["index"],
                                 json.dumps(ent["cmd"], ensure_ascii=False)))
            if appended:
                self.log.append(appended)
                self._trace("replicate", f"append {len(appended)}, last={self.log.last_index}")
            match = body["entries"][-1]["index"] if body["entries"] else prev_index
            self.log.commit_up_to(body["leader_commit"])
            self._apply_committed()
            self._reply(msg, {"success": True, "match": match})

    def on_append_reply(self, msg: Message) -> None:
        body = msg.body
        with self._lock:
            if self.role != LEADER:
                return
            peer = body["from"]
            rep = self.replication.get(peer)
            if rep is None:
                return
            if body.get("success"):
                rep.match_index = max(rep.match_index, body["match"])
                rep.next_index = rep.match_index + 1
                rep.last_ack = time.monotonic()
                self._advance_commit()
                self._maybe_end_lease_round()
            else:
                # nextIndex 回退：用 Follower 给出的提示一次性跳到正确位置
                hint = body.get("next_hint", rep.next_index - 1)
                rep.next_index = max(1, min(rep.next_index - 1, hint))
                self.metrics.next_index_backtracks += 1
                self.transport.send(self.id, peer, "AppendEntries",
                                    self._build_append(peer))

    def _maybe_end_lease_round(self) -> None:
        """本轮心跳已被多数派确认 -> 租约从确认时刻起算，置位 lease_confirmed。"""
        acked = 1 + sum(1 for r in self.replication.values()
                        if r.last_ack >= self.lease_round_start)
        if acked >= self.majority:
            self.lease_until_wall = self.now_wall_ms() + self.default_lease_ms
            self.lease_confirmed = True

    def _advance_commit(self) -> None:
        matches = [r.match_index for r in self.replication.values()]
        n = self.log.last_index
        e = self.log.get(n)
        if e is not None:
            copied = 1 + sum(1 for m in matches if m >= n)
            self.vote_trace.append({"t": round(time.monotonic() - self.t0, 4),
                                    "index": n, "term": e.term, "copied": copied,
                                    "committed": n <= self.log.commit_index})
        before = self.log.commit_index
        if self.log.advance_commit(self.current_term, matches, self.majority):
            self.commit_trace.append({"t": round(time.monotonic() - self.t0, 4),
                                      "from": before, "to": self.log.commit_index,
                                      "matches": sorted(matches, reverse=True)})
            self._apply_committed()

    # ================================================================== 提交与应用
    def _apply_committed(self) -> None:
        while self.log.applied_index < self.log.commit_index:
            idx = self.log.applied_index + 1
            entry = self.log.get(idx)
            if entry is None:
                self.log.applied_index = idx
                break
            outcome = None
            if self.on_apply is not None:
                outcome = self.on_apply(entry)
            self.log.applied_index = idx
            self.metrics.applied_entries += 1
            self.storage.set_meta("applied_index", idx)
            pending = self.pending.pop(idx, None)
            if pending is not None:
                if isinstance(outcome, dict) and outcome.get("conflict"):
                    # 乐观并发控制失败：条目已提交但未生效，客户端收到 conflict
                    pending.result = {"ok": False, "conflict": True, "index": idx,
                                      "term": entry.term, "error": "conflict"}
                else:
                    pending.result = {"ok": True, "index": idx, "term": entry.term}
                pending.event.set()
        self.commit_index = self.log.commit_index

    # ================================================================== 客户端写入
    def propose(self, cmd: dict, timeout: float = 5.0) -> dict:
        """客户端写：只有 Leader 接受。返回 {"ok", "index", "term"} 或 {"ok":False,...}。

        注意：等待提交**必须在 self._lock 之外**。追加、复制与登记 pending 在锁内完成，
        然后释放锁再等；提交推进（on_append_reply -> _advance_commit -> _apply_committed）
        由节点自己的事件循环线程在锁内完成。若持锁等待，事件循环就拿不到锁，
        应答永远处理不了，任何写请求都只能等到超时（曾导致"多数派齐了却提交不了"）。
        """
        with self._lock:
            if self.role != LEADER:
                return {"ok": False, "error": "not leader", "leader": self.leader_id,
                        "unavailable": True}
            entry = self.log.append_command(self.current_term, cmd)
            pending = PendingProposal(index=entry.index, term=self.current_term)
            self.pending[entry.index] = pending
            self.broadcast_append_entries()
            if not self.peers:
                self._advance_commit()
        pending.event.wait(timeout)
        with self._lock:
            if pending.event.is_set() and pending.result:
                if pending.result.get("ok") or pending.result.get("conflict"):
                    return pending.result
                err = pending.result.get("error", "unknown")
            else:
                err = "timeout"
            self.pending.pop(entry.index, None)
            return {"ok": False, "error": err, "unavailable": True,
                    "leader": self.leader_id}

    # ================================================================== 线性一致读
    def check_lease(self) -> bool:
        """租约读判定：Leader 在租约期内，且**最近一轮心跳已获多数派确认**。

        只判断"墙钟未到期"是错的：一个被网络分区的过期 Leader 仍认为租约有效，
        会返回旧值（违反 CP）。因此额外要求 `lease_confirmed`——它只在上一轮
        心跳收到多数派应答时置位，一旦 Follower 失联就不再续期，租约随即失效。

        正确性还依赖"时钟漂移有上界且小于租约长度"。给 Leader 注入正向时钟偏移
        会让租约被错误延长——这正是 E4 的实验入口。
        """
        if self.role != LEADER or not self.lease_confirmed:
            return False
        return self.now_wall_ms() < self.lease_until_wall

    def read_index(self, timeout: float = 2.0) -> dict:
        """ReadIndex 读：确认仍为 Leader 且状态机已应用 >= 本次 read_index。

        与 propose() 一样：等待 applied_index 追上时**不能持锁**，否则节点事件循环
        拿不到锁，无法推进 commit/applied，读请求只能等到超时。
        """
        start = time.monotonic()
        with self._lock:
            if self.role != LEADER:
                return {"ok": False, "error": "not leader", "leader": self.leader_id,
                        "unavailable": True}
            if self.check_lease():
                need = self.log.commit_index
            else:
                need = None
                read_index = self.log.commit_index
                round_start = self.lease_round_start
        if need is not None:
            # 租约路径：等待已应用点追上（锁外等待）
            while self.log.applied_index < need and time.monotonic() - start < timeout:
                time.sleep(0.0003)
            with self._lock:
                if self.role != LEADER:
                    self.metrics.read_rejected += 1
                    return {"ok": False, "error": "lost leadership", "unavailable": True}
                if self.log.applied_index < need:
                    # 状态机跟不上提交点：不能返回可能过期的值
                    self.metrics.read_rejected += 1
                    return {"ok": False, "error": "apply lag", "unavailable": True}
                self.metrics.lease_read_served += 1
                return {"ok": True, "read_index": need, "path": "lease",
                        "waited_ms": round((time.monotonic() - start) * 1000, 3)}
        self.broadcast_append_entries(heartbeat=True)
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            with self._lock:
                if self.role != LEADER:
                    self.metrics.read_rejected += 1
                    return {"ok": False, "error": "lost leadership", "unavailable": True}
                acked = 1 + sum(1 for r in self.replication.values()
                                if r.last_ack >= max(round_start, self.lease_round_start))
                ready = acked >= self.majority
            if ready:
                # 关键：必须等**已应用**（applied_index）追上 read_index 再读。
                # 只看 commit_index 不够——刚当选的 Leader 可能 commit_index 已推进，
                # 但状态机还没 apply，此时直接读会读到旧值（违反线性一致）。
                while (self.log.applied_index < read_index
                       and time.monotonic() < deadline):
                    time.sleep(0.0003)          # 锁外等待，让事件循环推进 apply
                with self._lock:
                    if self.role != LEADER:
                        self.metrics.read_rejected += 1
                        return {"ok": False, "error": "lost leadership",
                                "unavailable": True}
                    if self.log.applied_index >= read_index:
                        self.metrics.read_index_served += 1
                        return {"ok": True, "read_index": read_index,
                                "path": "read_index",
                                "waited_ms": round((time.monotonic() - start) * 1000, 3)}
            time.sleep(0.0005)
        self.metrics.read_rejected += 1
        return {"ok": False, "error": "read index timeout", "unavailable": True}

    # ================================================================== 观测
    def status(self) -> dict:
        with self._lock:
            return {
                "id": self.id, "group": self.group, "role": self.role,
                "term": self.current_term, "voted_for": self.voted_for,
                "leader": self.leader_id, "commit_index": self.log.commit_index,
                "applied_index": self.log.applied_index,
                "last_log_index": self.log.last_index, "last_log_term": self.log.last_term,
                "peers": list(self.peers), "majority": self.majority,
                "crashed": self.crashed,
                "rows": self.storage.kv_fingerprint()[0],
                "fingerprint": self.storage.kv_fingerprint()[1],
                "metrics": self.metrics.as_dict(),
            }

    def log_entries(self) -> list[LogEntry]:
        return self.log.all_entries()

    def _trace(self, kind: str, text: str) -> None:
        if os.environ.get("DDB_VERBOSE"):
            print(f"[{time.strftime('%H:%M:%S')}] [{self.group}/{self.id}] "
                  f"{kind}: {text}", flush=True)