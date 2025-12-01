"""消息通道：可注入丢包、延迟、分区、重排与时钟偏移。

设计要点
--------
* 每个节点一个收件箱 `Inbox`。`Transport.send(src, dst, msg)` 把消息包装上
  发送时刻、路径延迟等"信封"信息后投递；节点崩溃（crash）时收件箱被关闭，
  在途消息与后续消息全部丢失——这对应真实进程被杀后内核缓冲区被丢弃。
* 延迟在**发送时刻**采样：`delay = base + uniform(0, jitter)`，因此跨节点
  消息至少比本地调用慢一个 base 量级，不会出现"RPC 比本地函数还快"的假象。
* 网络分区用两个集合 (A, B) 表示：A 内互通、B 内互通、A 与 B 之间全部丢弃。
  只支持二分，五节点切成 3-2 用这一种就够了；要实现三片可用多个 `Partition`。
* 时钟偏移 `set_clock_skew(node, ms)` 只影响该节点 `now()` 返回的"墙钟"，
  用于租约读失效的实验；Raft 自身的超时判定使用单调时钟，不受其影响。

所有注入点都通过 `FaultInjector` 统一登记，便于证据打包（evidence/meta.txt）。
"""

from __future__ import annotations

import queue
import random
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Callable


# ---------------------------------------------------------------- 消息信封
@dataclass
class Message:
    src: str
    dst: str
    rpc: str                  # 逻辑 RPC 名（RequestVote / AppendEntries / ...）
    body: Any                 # 可 JSON 序列化的载荷
    sent_at: float = 0.0      # 发送方单调时钟
    delay_ms: float = 0.0     # 本次投递注入的延迟

    def to_json(self) -> dict:
        """消息可序列化：网络上传输的就是这个 dict。"""
        return {"src": self.src, "dst": self.dst, "rpc": self.rpc,
                "body": self.body, "sent_at": self.sent_at, "delay_ms": self.delay_ms}

    @staticmethod
    def from_json(d: dict) -> "Message":
        return Message(d["src"], d["dst"], d["rpc"], d["body"],
                       d.get("sent_at", 0.0), d.get("delay_ms", 0.0))


@dataclass
class _FaultState:
    partition: list[tuple[set[str], set[str]]] = field(default_factory=list)
    # (src, dst) -> {"loss": 0.2, "delay_ms": 50, "jitter_ms": 10, "attempts": 3}
    rules: dict[tuple[str, str], dict] = field(default_factory=dict)
    # node -> 墙钟偏移（毫秒）
    clock_skew: dict[str, float] = field(default_factory=dict)
    # (src, rpc) -> 剩余次数；>0 时丢弃该 RPC 的**第一条**发出的消息
    drop_first: dict[tuple[str, str], int] = field(default_factory=dict)

    def snapshot(self) -> dict:
        return {
            "partition": [[sorted(a), sorted(b)] for a, b in self.partition],
            "rules": {f"{s}->{d}": dict(r) for (s, d), r in self.rules.items()},
            "clock_skew_ms": dict(self.clock_skew),
            "drop_first": {f"{s}:{r}": n for (s, r), n in self.drop_first.items()},
        }


class FaultInjector:
    """故障注入统计。所有统计值都会写进 evidence 的 meta.txt。"""

    def __init__(self):
        self.lock = threading.Lock()
        self.sent = 0
        self.dropped_loss = 0
        self.dropped_partition = 0
        self.dropped_target_down = 0
        self.dropped_first = 0
        self.delayed = 0
        self.injected_delay_total_ms = 0.0

    def bump(self, name: str, amount: Any = 1) -> None:
        with self.lock:
            setattr(self, name, getattr(self, name, 0) + amount)

    def as_dict(self) -> dict:
        with self.lock:
            return {
                "messages_sent": self.sent,
                "messages_dropped_by_loss": self.dropped_loss,
                "messages_dropped_by_partition": self.dropped_partition,
                "messages_dropped_target_down": self.dropped_target_down,
                "messages_dropped_by_drop_first": self.dropped_first,
                "messages_delayed": self.delayed,
                "injected_delay_total_ms": round(self.injected_delay_total_ms, 3),
            }


class Inbox:
    """节点收件箱。崩溃后关闭，此后收到的消息直接丢弃。"""

    def __init__(self, node_id: str):
        self.node_id = node_id
        self.q: queue.Queue = queue.Queue()
        self.open = True
        self._lock = threading.Lock()

    def put(self, msg: Message) -> bool:
        with self._lock:
            if not self.open:
                return False
            self.q.put(msg)
            return True

    def get(self, timeout: float) -> Message | None:
        try:
            return self.q.get(timeout=timeout)
        except queue.Empty:
            return None

    def close(self) -> None:
        """模拟进程死亡：关闭收件箱并丢弃积压消息。"""
        with self._lock:
            self.open = False
        while True:
            try:
                self.q.get_nowait()
            except queue.Empty:
                break

    def reopen(self) -> None:
        with self._lock:
            self.open = True


class Transport:
    """单进程内的消息总线（模拟网络）。"""

    def __init__(self, seed: int = 20261026, base_ms: float = 1.0, jitter_ms: float = 2.0,
                 on_deliver: Callable[[Message], None] | None = None):
        self.rng = random.Random(seed)
        self.seed = seed
        self.base_ms = base_ms
        self.jitter_ms = jitter_ms
        self.inboxes: dict[str, Inbox] = {}
        self.state = _FaultState()
        self.faults = FaultInjector()
        self._lock = threading.Lock()
        self.on_deliver = on_deliver          # 交错点回调（检查器/追踪用）
        self.deliver_times: list[tuple[float, Message]] = []  # 时间线采样

    # ------------------------------------------------------------ 注册
    def register(self, node_id: str) -> Inbox:
        inbox = Inbox(node_id)
        self.inboxes[node_id] = inbox
        return inbox

    def node_down(self, node_id: str) -> bool:
        """节点是否处于崩溃状态（收件箱关闭）。"""
        inbox = self.inboxes.get(node_id)
        return inbox is None or not inbox.open

    def any_node_up(self, node_ids) -> bool:
        return any(not self.node_down(n) for n in node_ids)

    # ------------------------------------------------------------ 发送
    def send(self, src: str, dst: str, rpc: str, body: Any) -> float:
        """返回本次投递的延迟（毫秒）；-1 表示丢弃。"""
        msg = Message(src, dst, rpc, body, sent_at=time.monotonic())
        self.faults.bump("sent")

        with self._lock:
            st = self.state
            # 1) 收件方已崩溃
            inbox = self.inboxes.get(dst)
            if inbox is None or not inbox.open:
                self.faults.bump("dropped_target_down")
                return -1
            # 2) 分区
            for a, b in st.partition:
                if (src in a and dst in b) or (src in b and dst in a):
                    self.faults.bump("dropped_partition")
                    return -1
            # 3) 定向丢首条（用于制造"某条 AppendEntries 被丢"）
            key = (src, rpc)
            if st.drop_first.get(key, 0) > 0:
                st.drop_first[key] -= 1
                self.faults.bump("dropped_first")
                return -1
            # 4) 定向链路规则：丢包率 / 延迟
            rule = st.rules.get((src, dst)) or st.rules.get((src, "*")) or st.rules.get(("*", dst))
            loss = float(rule.get("loss", 0.0)) if rule else 0.0
            if loss > 0 and self.rng.random() < loss:
                self.faults.bump("dropped_loss")
                return -1
            base = rule["delay_ms"] if rule and "delay_ms" in rule else self.base_ms
            jitter = rule.get("jitter_ms", self.jitter_ms) if rule else self.jitter_ms
            delay = float(base) + (self.rng.uniform(0, jitter) if jitter > 0 else 0.0)
            if rule and "delay_ms" in rule:
                reorder = float(rule.get("reorder", 0.0))
                if reorder > 0:
                    delay += self.rng.uniform(0, reorder)

        msg.delay_ms = delay
        if delay > 0:
            self.faults.bump("delayed")
            self.faults.bump("injected_delay_total_ms", delay)
        timer = threading.Timer(delay / 1000.0, self._deliver, args=(msg,))
        timer.daemon = True
        timer.start()
        return delay

    def _deliver(self, msg: Message) -> None:
        inbox = self.inboxes.get(msg.dst)
        if inbox is None or not inbox.put(msg):
            self.faults.bump("dropped_target_down")
            return
        now = time.monotonic()
        with self._lock:
            if len(self.deliver_times) < 200000:
                self.deliver_times.append((now, msg))
        if self.on_deliver is not None:
            self.on_deliver(msg)

    # ------------------------------------------------------------ 故障注入
    def set_partition(self, side_a: set[str], side_b: set[str]) -> None:
        with self._lock:
            self.state.partition.append((set(side_a), set(side_b)))

    def clear_partition(self) -> None:
        with self._lock:
            self.state.partition.clear()

    def partitioned(self, a: str, b: str) -> bool:
        """a 与 b 之间是否被**网络分区**隔断（与节点是否崩溃无关）。

        `node_down()` 只看收件箱是否关闭，看不到分区。选举需要判断"我这一侧
        还能否凑出多数派"，必须用这个函数；否则被隔离的旧 Leader 会误以为
        同伴都在，继续接受写请求（E2 曾因此需要另加探针写才测得出）。
        """
        if a == b:
            return False
        with self._lock:
            for side_a, side_b in self.state.partition:
                if (a in side_a and b in side_b) or (a in side_b and b in side_a):
                    return True
        return False

    def reachable(self, a: str, b: str) -> bool:
        """a 能否与 b 通信：对端未崩溃，且两者之间没有被分区隔断。"""
        return (not self.node_down(b)) and not self.partitioned(a, b)

    def set_rule(self, src: str, dst: str, **rule) -> None:
        """rule: loss / delay_ms / jitter_ms / reorder。src 或 dst 可用 "*" 通配。"""
        with self._lock:
            self.state.rules[(src, dst)] = dict(rule)

    def clear_rules(self) -> None:
        with self._lock:
            self.state.rules.clear()

    def set_clock_skew(self, node: str, ms: float) -> None:
        with self._lock:
            self.state.clock_skew[node] = ms

    def clock_skew(self, node: str) -> float:
        with self._lock:
            return self.state.clock_skew.get(node, 0.0)

    def drop_first_message(self, src: str, rpc: str, count: int = 1) -> None:
        with self._lock:
            self.state.drop_first[(src, rpc)] = self.state.drop_first.get((src, rpc), 0) + count

    def snapshot(self) -> dict:
        with self._lock:
            return self.state.snapshot()

    def latency_histogram(self) -> dict:
        """真实投递延迟（信封 delay）分布，用于延迟相关实验的附表。"""
        with self._lock:
            delays = [m.delay_ms for _, m in self.deliver_times]
        if not delays:
            return {}
        delays.sort()
        n = len(delays)
        return {
            "count": n,
            "p50": round(delays[n // 2], 3),
            "p99": round(delays[min(n - 1, int(n * 0.99))], 3),
            "max": round(delays[-1], 3),
        }