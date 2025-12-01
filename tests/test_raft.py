"""方向一测试：Raft 选举、日志复制、跨任期提交、线性一致读、持久化恢复。

运行：python -m pytest tests/test_raft.py -q
或（不依赖 pytest）：python -m tests.test_raft
"""

from __future__ import annotations

import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from ddb.checker import History, HistoryGenerator, LinearizabilityChecker, Op
from ddb.cluster import Cluster
from ddb.raftlog import LogEntry, RaftLog
from ddb.replicated_kv import RVClient
from ddb.storage import Storage


class Env:
    """一个 3 副本的单组 KV 集群，供各用例复用。"""

    def __init__(self, replicas: int = 3, data_dir: str = "./data/_test"):
        self.cluster = Cluster(num_groups=1, replicas=replicas, num_catalog=replicas,
                               data_dir=data_dir)
        self.cluster.start()
        self.cluster.wait_ready()
        members = [self.cluster.nodes[n] for n in self.cluster.groups["g1"]]
        self.client = RVClient(members, self.cluster.nodes)

    def close(self):
        self.cluster.stop()
        import time
        time.sleep(0.1)              # 等节点线程退出，释放 SQLite 句柄


# ====================================================================== 选举

def _tmpdir() -> str:
    """返回一个工作区内的临时目录。

    不用 tempfile.mkdtemp()：本机系统 TEMP 在某些会话下不可写，
    SQLite 会以 "unable to open database file" 失败，看起来像代码 bug。
    """
    import os
    import shutil

    base = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "_tmp")
    os.makedirs(base, exist_ok=True)
    d = os.path.join(base, f"case_{os.getpid()}_{len(os.listdir(base))}")
    shutil.rmtree(d, ignore_errors=True)
    os.makedirs(d, exist_ok=True)
    return d


def test_elects_single_leader():
    env = Env()
    try:
        leaders = [n for n in env.cluster.groups["g1"]
                   if env.cluster.nodes[n].raft.role == "Leader"]
        assert len(leaders) == 1, f"期望恰好一个 Leader，实际 {leaders}"
        st = env.cluster.nodes[leaders[0]].raft.status()
        assert st["term"] >= 1
    finally:
        env.close()


def test_election_timeout_is_randomized():
    """选举超时必须在 [T, 2T) 内均匀分布，否则同时超时会导致选票被瓜分。"""
    env = Env()
    try:
        node = env.cluster.nodes[env.cluster.groups["g1"][1]].raft
        samples = [node._new_timeout() * 1000 for _ in range(400)]
        T = node.election_timeout_ms
        assert min(samples) >= T and max(samples) < 2 * T
        spread = (max(samples) - min(samples)) / T
        assert spread > 0.8, f"随机化幅度不足：{spread:.2f}"
    finally:
        env.close()


def test_no_double_vote_in_same_term():
    """同一任期内 voted_for 只能被设置一次（本用例直接检查持久化字段）。"""
    env = Env()
    try:
        nid = env.cluster.groups["g1"][0]
        leader = env.client.leader()
        assert leader is not None
        # 让某个 Follower 与 Leader 同任期，检查它的 voted_for 不会被改写
        other = [n for n in env.cluster.groups["g1"] if n != leader.id][0]
        node = env.cluster.nodes[other].raft
        term_before = node.current_term
        voted_before = node.voted_for
        node.become_follower(node.current_term)         # 同任期降级不应清票
        assert node.voted_for == voted_before
        assert node.current_term == term_before
    finally:
        env.close()


# ====================================================================== 复制
def test_log_replication_and_catchup():
    env = Env()
    try:
        for i in range(30):
            r = env.client.put(f"k{i}", i)
            assert r.ok, r
        # 所有副本的 commit_index 最终一致
        deadline = time.time() + 5
        while time.time() < deadline:
            idx = {n: env.cluster.nodes[n].raft.log.commit_index
                   for n in env.cluster.groups["g1"]}
            if len(set(idx.values())) == 1 and next(iter(idx.values())) >= 30:
                break
            time.sleep(0.02)
        assert len(set(idx.values())) == 1, f"副本提交进度不一致：{idx}"
    finally:
        env.close()


def test_persisted_log_survives_restart():
    """持久化：重启后日志与任期必须恢复（直接测 Storage 层）。"""
    import tempfile
    import os

    d = _tmpdir()
    path = os.path.join(d, "s.db")
    st = Storage(path, "n1")
    st.set_meta_many({"current_term": 7, "voted_for": "n2"})
    st.append_entries([(1, 1, '{"op":"NOOP"}'), (2, 1, '{"op":"PUT"}')])
    st.close()
    st2 = Storage(path, "n1")
    assert st2.get_meta("current_term") == 7, st2.get_meta("current_term")
    assert st2.get_meta("voted_for") == "n2", st2.get_meta("voted_for")
    assert st2.last_log_index() == 2, st2.last_log_index()
    assert st2.entry(2)[0] == 1 and st2.entry(1)[0] == 1
    st2.close()


# ====================================================================== 提交规则
def test_cross_term_commit_rule():
    """跨任期提交：旧任期条目即使被多数派复制，也不得仅凭副本计数提交。"""
    import tempfile
    import os

    d = _tmpdir()
    log = RaftLog(Storage(os.path.join(d, "a.db"), "t"))
    log.append_command(1, {"op": "PUT_ROWS", "table": "x", "rows": []})
    log.append_command(1, {"op": "PUT_ROWS", "table": "x", "rows": []})   # 旧任期两条
    # 当前是任期 2 的 Leader，三个 Follower 都已复制到 index=2
    log.current = 2
    changed = log.advance_commit(current_term=2, match_indices=[2, 2, 2], majority=2)
    assert not changed and log.commit_index == 0, "旧任期条目被错误提交"
    # 追加一条当前任期条目并被多数派复制后，才允许顺带提交之前的旧条目
    log.append_command(2, {"op": "NOOP"})
    changed = log.advance_commit(current_term=2, match_indices=[3, 3, 0], majority=2)
    assert changed and log.commit_index == 3, f"commit_index={log.commit_index}"


# ====================================================================== 线性一致读
def _wait_leader_committed(env, group: str = "g1", timeout: float = 5.0):
    """等新 Leader 把自己的 NOOP 提交完（commit >= last），否则读会停留在旧提交点。"""
    deadline = time.time() + timeout
    while time.time() < deadline:
        for nid in env.cluster.groups[group]:
            n = env.cluster.nodes[nid].raft
            if (n.role == "Leader" and not n.crashed
                    and n.log.last_index > 0
                    and n.log.commit_index >= n.log.last_index):
                return nid
        time.sleep(0.005)
    raise AssertionError("新 Leader 未就绪")


def test_linearizable_read_after_write():
    env = Env()
    try:
        env.client.put("x", "v1")
        assert env.client.get("x").value == "v1"
        env.client.put("x", "v2")
        assert env.client.get("x").value == "v2"
        env.client.delete("x")
        assert env.client.get("x").value is None
    finally:
        env.close()


def test_read_index_rejects_without_majority():
    """多数派失联时读请求必须被拒绝（CP 选择），而不是返回可能过期的本地值。"""
    env = Env()
    try:
        env.client.put("x", "v")
        leader = env.client.leader()
        members = env.cluster.groups["g1"]
        others = [n for n in members if n != leader.id]
        env.cluster.transport.set_partition({leader.id}, set(others))
        time.sleep(0.4)
        r = env.client.get("x", timeout=0.5)
        assert not r.ok, "少数派上仍成功读出，违反 CP"
    finally:
        env.close()


def test_reads_survive_leader_crash():
    """破坏实验（可复现版）：杀掉 Leader，已确认写入不得丢失。"""
    env = Env()
    try:
        for i in range(20):
            assert env.client.put(f"k{i}", i).ok
        acked = 20
        leader = env.client.leader()
        leader.crash()
        _wait_leader_committed(env)
        for i in range(acked):
            r = env.client.get(f"k{i}")
            assert r.ok and r.value == str(i), f"k{i} 丢失：{r}"
    finally:
        env.close()


# ====================================================================== 检查器
def test_checker_detects_all_known_histories():
    gen = HistoryGenerator()
    ck = LinearizabilityChecker()
    assert ck.check(gen.correct(80)).linearizable
    assert not ck.check(gen.non_atomic()).linearizable
    assert not ck.check(gen.torn_write()).linearizable
    assert not ck.check(gen.stale_read(50)).linearizable


def test_checker_on_real_cluster_history():
    """真实并发历史：多线程并发 put/get，历史应被判定为可线性化。"""
    env = Env()
    try:
        from ddb.replicated_kv import HistoryRecorder

        rec = HistoryRecorder()
        errors = []

        def worker(wid: int):
            for i in range(15):
                key = f"k{(wid * 7 + i) % 4}"
                ctx = rec.begin("put", key, f"w{wid}-{i}")
                r = env.client.put(key, f"w{wid}-{i}")
                rec.end(ctx, "ok", r.ok)
                ctx = rec.begin("get", key)
                g = env.client.get(key)
                rec.end(ctx, g.value, g.ok)

        threads = [threading.Thread(target=worker, args=(w,)) for w in range(3)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        hist = rec.to_history()
        assert len(hist) > 50
        v = LinearizabilityChecker().check(hist)
        assert v.linearizable, f"真实历史被判为不可线性化：{v}"
    finally:
        env.close()


# ====================================================================== 运行器
def main() -> int:
    cases = [(name, fn) for name, fn in sorted(globals().items())
             if name.startswith("test_") and callable(fn)]
    failed = 0
    for name, fn in cases:
        t0 = time.perf_counter()
        try:
            fn()
            print(f"[PASS] {name}  ({time.perf_counter() - t0:.2f}s)")
        except Exception as e:
            failed += 1
            print(f"[FAIL] {name}: {type(e).__name__}: {e}")
    print(f"\n{len(cases) - failed}/{len(cases)} passed")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())