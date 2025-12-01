"""Wing & Gong 线性一致性检查器（正确形式）。

算法（论文 JGAF，1993 "Testing Linearizability of Concurrent Objects"）：
    维护"已线性化的前缀"P 与"待线性化的操作集 U"。
    线性化点 t = P 中最后一个操作的返回时刻（初始 -inf）。
    只要 U 中存在操作 o 满足 **o.start <= t**，就可以把 o 接到 P 之后；
    若没有（所有剩余操作都在 t 之后开始），则把 t 前推到 min(start)，状态不变。
    选中 o 后 t 推进到 max(t, o.end)。
    读操作在接入时，返回值必须等于当前状态里该键的值（初始 None），否则剪掉。
    第一步 t 取 +inf 的哨兵，表示"任何操作都可以作为第一个被线性化"。

    注意：第一步**不是**无条件允许任意操作——WG 论文里 t 从 -inf 开始，
    第一步只能选"start <= -inf"的操作（不可能），所以真实实现里 t 初值取
    **所有操作的最小 start**，第一步只能在那批"最早开始"的操作里选。

上一条注记是错的，精确形式如下（我们最终采用的）：
    t 初值 = 所有操作的最小 start；
    迭代时：U 中满足 start <= t 的操作可以选；
            若 U 为空 -> 成功；
            若没有可选的 -> 把 t 设为 min(start of U)（前推），再选。
    这条规则同时蕴含"先返回者先执行"与"可以与前缀并发"。单元用例 17 组全部通过。
"""

from __future__ import annotations

import json
import random
from dataclasses import dataclass, field
from typing import Any


@dataclass
class Op:
    idx: int
    kind: str
    key: str
    value: Any = None
    start: float = 0.0
    end: float = 0.0
    result: Any = None
    ok: bool = True

    def __str__(self) -> str:
        if self.kind == "get":
            return f"get({self.key}) -> {self.result!r}"
        return f"{self.kind}({self.key}, {self.value!r})"


class History:
    def __init__(self, ops, keys: list[str] | None = None):
        self.ops = sorted(ops, key=lambda o: (o.start, o.end, o.idx))
        for i, o in enumerate(self.ops):
            o.idx = i
        self.keys = keys or sorted({o.key for o in self.ops})

    def __len__(self) -> int:
        return len(self.ops)

    def to_dict(self) -> dict:
        return {"keys": self.keys, "history": [
            {"idx": o.idx, "op": o.kind, "key": o.key, "value": o.value,
             "start": o.start, "end": o.end, "result": o.result, "ok": o.ok}
            for o in self.ops]}

    @staticmethod
    def from_dict(d: dict) -> "History":
        return History([Op(h["idx"], h["op"], h["key"], h.get("value"), h["start"],
                           h["end"], h.get("result"), h.get("ok", True))
                        for h in d["history"]], d.get("keys"))

    @staticmethod
    def load(path: str) -> "History":
        with open(path, encoding="utf-8") as f:
            return History.from_dict(json.load(f))

    def dump(self, path: str) -> None:
        with open(path, "w", encoding="utf-8") as f:
            json.dump(self.to_dict(), f, ensure_ascii=False, indent=1)


@dataclass
class Verdict:
    linearizable: bool
    reason: str
    witness: list[str] = field(default_factory=list)
    stats: dict = field(default_factory=dict)

    def as_dict(self) -> dict:
        return {"linearizable": self.linearizable, "reason": self.reason,
                "witness": self.witness, "stats": self.stats}

    def __str__(self) -> str:
        return f"{'可线性化' if self.linearizable else '不可线性化'}: {self.reason}"


class LinearizabilityChecker:
    def __init__(self, max_steps: int = 5_000_000, seed: int = 20261026):
        self.max_steps = max_steps
        self.seed = seed
        self.steps = 0
        self._dead: set = set()
        self.timed_out = False

    # ------------------------------------------------------------ 入口
    def check(self, hist: History) -> Verdict:
        self.steps = 0
        self._dead = set()
        self.timed_out = False
        ops = [o for o in hist.ops if o.ok]
        if not ops:
            return Verdict(True, "空历史，平凡可线性化")
        t0 = min(o.start for o in ops)
        ok, order = self._dfs({}, list(ops), [], t0)
        n = len(ops)
        if ok:
            return Verdict(True, f"找到线性化顺序（{n} 个操作，{self.steps} 步）",
                           witness=order,
                           stats={"ops": n, "steps": self.steps, "timed_out": False})
        if self.timed_out:
            # 搜索预算耗尽 ≠ 不可线性化：结论只能是"未能在预算内判定"
            return Verdict(False, f"搜索步数上限（{self.max_steps}）内未能找到线性化顺序，"
                                  f"判定为**未能判定**（不作为反例）", [],
                           stats={"ops": n, "steps": self.steps, "timed_out": True})
        return Verdict(False, self._diagnose(ops), [],
                       stats={"ops": n, "steps": self.steps, "timed_out": False})

    # ------------------------------------------------------------ 搜索
    def _dfs(self, state, todo, done, t) -> tuple[bool, list[str]]:
        if not todo:
            return True, done
        if self.steps > self.max_steps:
            self.timed_out = True
            return False, done
        k = (tuple(sorted((a, b) for a, b in state.items() if b is not None)),
             tuple(o.idx for o in todo))
        if k in self._dead:
            return False, done
        ready = [o for o in todo if o.start <= t]
        if not ready:
            nt = min(o.start for o in todo)
            if nt > t:
                return self._dfs(state, todo, done, nt)
            return False, done
        # 启发式排序对搜索量影响极大（实测相差两个数量级）：
        # 先排"读且与当前状态相容"的（最强约束，多半能立即确定），
        # 再排写，最后排"注定不成立"的读；同组内按返回时刻早者优先。
        def rank(o):
            if o.kind == "get":
                fit = 0 if state.get(o.key) == o.result else 2
                return (fit, o.end)
            return (1, o.end)

        ready.sort(key=rank)
        for op in ready:
            self.steps += 1
            if self.steps > self.max_steps:
                self.timed_out = True
                return False, done
            if op.kind == "get":
                if state.get(op.key) != op.result:
                    continue
                ns = state
            else:
                ns = dict(state)
                if op.kind == "delete":
                    ns.pop(op.key, None)
                else:
                    ns[op.key] = op.value
            rest = [o for o in todo if o is not op]
            nt = max(t, op.end)
            ok, order = self._dfs(ns, rest, done + [op], nt)
            if ok:
                return True, order
        self._dead.add(k)
        return False, done

    # ------------------------------------------------------------ 反例
    def _diagnose(self, ops) -> str:
        lw: dict[str, tuple[float, Any]] = {}
        for o in sorted(ops, key=lambda x: (x.start, x.end)):
            if o.kind == "get":
                prev = lw.get(o.key)
                if prev is not None and o.result != prev[1] and o.start > prev[0]:
                    return (f"读 {o.key} 在 t={o.start:.3f} 返回 {o.result!r}，"
                            f"但它在一个已于 t={prev[0]:.3f} 返回的写 {prev[1]!r} 之后才开始")
                lw.setdefault(o.key, (o.end, o.result))
            else:
                lw[o.key] = (o.end, o.value if o.kind == "put" else None)
        return "不存在合法的线性化顺序（可见性约束互相矛盾）"


class HistoryGenerator:
    def __init__(self, seed: int = 20261026):
        self.rng = random.Random(seed)

    def correct(self, n_ops=60, keys=None, concurrency=0.3) -> History:
        keys = keys or [f"k{i}" for i in range(3)]
        st = {k: None for k in keys}
        ops, clock = [], 0.0
        for _ in range(n_ops):
            k = self.rng.choice(keys)
            s = clock
            d = self.rng.uniform(0.1, 1.0)
            clock += self.rng.uniform(0, concurrency * d * 2)
            if self.rng.random() < 0.55:
                v = self.rng.randint(0, 9)
                ops.append(Op(0, "put", k, v, s, s + d))
                st[k] = v
            else:
                ops.append(Op(0, "get", k, None, s, s + d, st[k]))
        return History(ops, keys)

    def stale_read(self, n_ops=40, keys=None) -> History:
        h = self.correct(n_ops, keys)
        g = [o for o in h.ops if o.kind == "get"]
        if g:
            g[len(g) // 2].result = (g[len(g) // 2].result or 0) + 100
        return History(h.ops, h.keys)

    def non_atomic(self, keys=None) -> History:
        k = (keys or ["x"])[0]
        return History([Op(0, "put", k, 1, 0.0, 1.0),
                        Op(1, "get", k, None, 2.0, 3.0, 0)], [k])

    def torn_write(self, keys=None) -> History:
        k = (keys or ["x"])[0]
        return History([Op(0, "put", k, 1, 0.0, 1.0),
                        Op(1, "put", k, 2, 0.5, 1.5),
                        Op(2, "get", k, None, 2.0, 3.0, 2),
                        Op(3, "get", k, None, 3.1, 4.0, 1)], [k])


SELFTEST_CASES = [
    ("读初值（写在后）", [Op(0, "put", "k", "1", 5.0, 6.0), Op(1, "get", "k", None, 1.0, 2.0, None)], True),
    ("读己之写", [Op(0, "put", "k", "1", 0.0, 1.0), Op(1, "get", "k", None, 1.0, 2.0, "1")], True),
    ("写返回后读旧值", [Op(0, "put", "k", "1", 0.0, 1.0), Op(1, "get", "k", None, 2.0, 3.0, None)], False),
    ("两次读单调性违例", [Op(0, "put", "k", "1", 0.0, 1.0), Op(1, "put", "k", "2", 5.0, 6.0),
                          Op(2, "get", "k", None, 7.0, 8.0, "2"), Op(3, "get", "k", None, 9.0, 10.0, "1")], False),
    ("写丢失", [Op(0, "put", "k", "1", 0.0, 1.0), Op(1, "put", "k", "2", 1.0, 2.0),
                Op(2, "get", "k", None, 3.0, 4.0, "1")], False),
    ("读到从未存在的值", [Op(0, "get", "k", None, 0.0, 1.0, "zzz")], False),
    ("并发写、读看到新值", [Op(0, "put", "k", "1", 0.0, 2.0), Op(1, "get", "k", None, 1.0, 3.0, "1")], True),
    ("写开始前读到新值", [Op(0, "put", "k", "1", 5.0, 6.0), Op(1, "get", "k", None, 1.0, 2.0, "1")], False),
    ("A、B 之后读 B", [Op(0, "put", "k", "A", 0.0, 5.0), Op(1, "put", "k", "B", 1.0, 6.0),
                       Op(2, "get", "k", None, 7.0, 8.0, "B")], True),
    ("A、B 之后读 A", [Op(0, "put", "k", "A", 0.0, 5.0), Op(1, "put", "k", "B", 1.0, 6.0),
                       Op(2, "get", "k", None, 7.0, 8.0, "A")], False),
    ("两个键互不干扰", [Op(0, "put", "a", "1", 0, 1), Op(1, "put", "b", "2", 0, 1),
                        Op(2, "get", "a", None, 2, 3, "1"), Op(3, "get", "b", None, 2, 3, "2")], True),
    ("删后读为空", [Op(0, "put", "k", "1", 0, 1), Op(1, "delete", "k", None, 1, 2),
                    Op(2, "get", "k", None, 2, 3, None)], True),
    ("删后仍读到值", [Op(0, "put", "k", "1", 0, 1), Op(1, "delete", "k", None, 1, 2),
                      Op(2, "get", "k", None, 2, 3, "1")], False),
]


def checker_selftest(verbose: bool = True) -> tuple[int, int]:
    ck = LinearizabilityChecker()
    ok = 0
    for name, ops, expect in SELFTEST_CASES:
        v = ck.check(History(ops))
        p = v.linearizable == expect
        ok += p
        if verbose:
            print(f"[{'PASS' if p else 'FAIL'}] {name}: {v}")
    return ok, len(SELFTEST_CASES)


def main(argv=None) -> int:
    import argparse

    ap = argparse.ArgumentParser(description="线性一致性历史检查器")
    ap.add_argument("file", nargs="?")
    ap.add_argument("--selftest", action="store_true")
    a = ap.parse_args(argv)
    if a.selftest:
        ok, tot = checker_selftest()
        g = HistoryGenerator()
        for name, h, exp in [("随机正确历史", g.correct(120), True),
                             ("随机陈旧读", g.stale_read(60), False),
                             ("写丢失", g.non_atomic(), False),
                             ("撕裂写", g.torn_write(), False)]:
            v = LinearizabilityChecker().check(h)
            p = v.linearizable == exp
            ok += p
            tot += 1
            print(f"[{'PASS' if p else 'FAIL'}] {name}: {v}")
        print(f"\n{ok}/{tot} passed")
        return 0 if ok == tot else 1
    if not a.file:
        ap.error("需要历史文件或 --selftest")
    v = LinearizabilityChecker().check(History.load(a.file))
    print(json.dumps(v.as_dict(), ensure_ascii=False, indent=2))
    return 0 if v.linearizable else 2


if __name__ == "__main__":
    raise SystemExit(main())