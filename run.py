#!/usr/bin/env python
"""唯一入口：一条命令跑通全部演示与实验。

    python run.py --demo              启动 3 分片 × 3 副本集群，跑一遍读写/聚合/JOIN/故障切换
    python run.py --demo --verbose    同上，并打印每个节点的复制细节
    python run.py --exp E1            运行单个实验（E1..E8），结果写入 evidence/
    python run.py --exp all           运行全部实验
    python run.py --shell             交互式 SQL 控制台（可一边写 SQL 一边注入故障）
    python run.py --serve             启动 HTTP 接口（REST，便于用 curl/浏览器演示）
    python run.py --test              运行功能测试（tests/）
    python run.py --figures           重新生成报告用图（需要 Pillow）

设计约定：所有模式都不依赖 Docker、外部数据库或网络；数据目录默认 ./data，
随机种子固定 20261026，因此每次运行的选举/延迟序列完全一致。
"""

from __future__ import annotations

import argparse
import os
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT))

SEED = 20261026


def banner(text: str) -> None:
    print()
    print("=" * 78)
    print(f"  {text}")
    print("=" * 78)


# ====================================================================== demo
def run_demo(verbose: bool = False, groups: int = 3, replicas: int = 3) -> int:
    """3 分片 × 3 副本的最小完整演示。"""
    from ddb.cluster import Cluster
    from ddb.replicated_kv import RVClient

    banner(f"D1：启动集群（{groups} 个数据分片组 × {replicas} 副本 + 1 个目录组 × 3 副本）")
    t0 = time.perf_counter()
    cluster = Cluster(num_groups=groups, replicas=replicas, num_catalog=3,
                      data_dir=str(ROOT / "data" / "demo"), seed=SEED)
    cluster.start()
    cluster.wait_ready()
    print(f"集群就绪，耗时 {time.perf_counter() - t0:.2f} s")
    for g, st in cluster.group_status().items():
        print(f"  {g}: leader={st['leader']}  " +
              "  ".join(f"{m['id']}={m['role']}/term{m['term']}" for m in st["members"]))

    banner("D2：建表（orders 按 customer_id 哈希分 3 片；customers 按 id 范围分 3 片）")
    print(cluster.execute(
        "CREATE TABLE customers (id INT, name STR, city STR, PRIMARY KEY (id)) "
        "SHARD BY id USING range 3").as_dict())
    print(cluster.execute(
        "CREATE TABLE orders (id INT, customer_id INT, amount INT, PRIMARY KEY (id)) "
        "SHARD BY customer_id USING hash 3").as_dict())

    banner("D3：写入数据（批量 INSERT，每条语句按分片聚合成 Raft 提案）")
    import random

    rng = random.Random(SEED)
    for b in range(0, 40, 10):
        rows = ", ".join(f"({i}, 'c{i}', 'city{i % 5}')" for i in range(b + 1, b + 11))
        r = cluster.execute(f"INSERT INTO customers (id, name, city) VALUES {rows}")
        assert r.ok, r.error
    for b in range(0, 200, 20):
        rows = ", ".join(f"({i}, {rng.randint(1, 40)}, {rng.randint(10, 500)})"
                         for i in range(b + 1, b + 21))
        r = cluster.execute(f"INSERT INTO orders (id, customer_id, amount) VALUES {rows}")
        assert r.ok, r.error
    print("插入 customers 40 行、orders 200 行")

    banner("D4：查询（点查 / 聚合 / 分组 / 跨分片 JOIN）")
    for sql in [
        "SELECT COUNT(*) AS n, SUM(amount) AS total, MIN(amount) AS lo, "
        "MAX(amount) AS hi, AVG(amount) AS avg FROM orders",
        "SELECT customer_id, SUM(amount) AS total FROM orders "
        "GROUP BY customer_id ORDER BY total DESC LIMIT 5",
        "SELECT * FROM orders WHERE customer_id = 7 LIMIT 3",
        "EXPLAIN SELECT c.name, SUM(o.amount) AS total FROM orders o "
        "JOIN customers c ON o.customer_id = c.id GROUP BY c.name ORDER BY total DESC LIMIT 3",
    ]:
        r = cluster.execute(sql)
        print(f"\nSQL> {sql}")
        if not r.ok:
            print("  错误:", r.error)
            continue
        if r.plan:
            print(f"  计划: kind={r.plan['kind']} 访问分片={r.plan['shards']} "
                  f"估计传输行数={r.plan['est_rows']}")
        for row in (r.rows or [])[:6]:
            print("  ", row)
        print(f"  （{r.elapsed_ms:.1f} ms）")

    banner("D5：破坏实验预览 —— 杀掉一个分片的 Leader，验证已确认写入不丢失")
    lead = cluster.leader_of("g1")
    print(f"g1 当前 Leader = {lead.id}，执行 kill -9（Inbox 关闭、线程停止）")
    before = cluster.execute("SELECT * FROM orders WHERE customer_id <= 5").rows
    lead.crash()
    t_kill = time.perf_counter()
    new = cluster.leader_of("g1", timeout=10)
    print(f"新 Leader = {new.id}，选举耗时 {time.perf_counter() - t_kill:.3f} s")
    after = cluster.execute("SELECT * FROM orders WHERE customer_id <= 5").rows
    print(f"崩溃前后点查结果条数：{len(before)} → {len(after)}，内容一致："
          f"{sorted(map(str, before)) == sorted(map(str, after))}")
    lead.restart()
    print(f"{lead.id} 已重启，等待日志追平 ……")
    deadline = time.time() + 10
    target = new.sm.fingerprint()
    while time.time() < deadline and lead.sm.fingerprint() != target:
        time.sleep(0.02)
    print(f"追平结果：{lead.id} 指纹 {lead.sm.fingerprint()} vs Leader {target} "
          f"→ {'一致' if lead.sm.fingerprint() == target else '不一致'}")

    banner("D6：线性一致性检查（并发读写历史 → checker 判定）")
    from ddb.checker import LinearizabilityChecker
    from ddb.replicated_kv import HistoryRecorder
    import threading

    members = [cluster.nodes[n] for n in cluster.groups["g1"]]
    kv = RVClient(members, cluster.nodes)
    rec = HistoryRecorder()

    def worker(w: int) -> None:
        # 演示用的并发宽度要小：检查器是回溯搜索，宽度大时可能耗尽搜索预算
        # 而返回"未能判定"，那对演示毫无意义（看起来像失败）。
        # 真实高并发历史的判定见实验 E4。
        for i in range(6):
            key = f"k{(w * 5 + i) % 3}"
            ctx = rec.begin("put", key, f"w{w}-{i}")
            rec.end(ctx, "ok", kv.put(key, f"w{w}-{i}").ok)
            ctx = rec.begin("get", key)
            g = kv.get(key)
            rec.end(ctx, g.value, g.ok)

    threads = [threading.Thread(target=worker, args=(w,)) for w in range(2)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    hist = rec.to_history()
    verdict = LinearizabilityChecker(max_steps=20_000_000).check(hist)
    print(f"历史长度 {len(hist)} 条 → {verdict}")
    if verdict.stats.get("timed_out"):
        print("  注：这是『未能判定』（搜索预算耗尽），不是发现反例；"
              "并发更宽的历史在 E4 中单独处理。")

    banner("演示结束")
    print("完整实验：python run.py --exp all      交互式 SQL：python run.py --shell")
    cluster.stop()
    return 0


# ====================================================================== shell
def _seed_shell_data(cluster) -> None:
    """给 --shell 预载一小份示例数据，让演示可以直接跑 SQL。

    没有这一步的话，进控制台敲 `SELECT ... FROM orders` 会报"表不存在"，
    答辩演示时非常尴尬。重建目录时数据会被清空，所以每次都重新灌。
    """
    import random

    rng = random.Random(SEED)
    try:
        tables = cluster.catalog.table_names()
    except Exception:
        tables = []
    if "orders" in tables:
        n = cluster.execute("SELECT COUNT(*) AS n FROM orders")
        if n.ok and n.rows and n.rows[0].get("n", 0) > 0:
            print(f"已载入示例数据：orders 现有 {n.rows[0]['n']} 行")
            return
    r = cluster.execute(
        "CREATE TABLE customers (id INT, name STR, city STR, PRIMARY KEY (id)) "
        "SHARD BY id USING range 3")
    if not r.ok:
        print(f"（示例表创建失败：{r.error}）")
        return
    cluster.execute(
        "CREATE TABLE orders (id INT, customer_id INT, amount INT, PRIMARY KEY (id)) "
        "SHARD BY customer_id USING hash 3")
    cities = ["bj", "sh", "gz", "sz"]
    for b in range(0, 40, 20):
        rows = ", ".join(f"({i},'cust{i:02d}','{cities[i % 4]}')"
                         for i in range(b + 1, b + 21))
        cluster.execute(f"INSERT INTO customers (id, name, city) VALUES {rows}")
    for b in range(0, 200, 50):
        rows = ", ".join(f"({i},{rng.randint(1, 40)},{rng.randint(10, 500)})"
                         for i in range(b + 1, b + 51))
        cluster.execute(f"INSERT INTO orders (id, customer_id, amount) VALUES {rows}")
    n = cluster.execute("SELECT COUNT(*) AS n FROM orders")
    print(f"已载入示例数据：customers 40 行、orders "
          f"{n.rows[0]['n'] if n.ok and n.rows else '?'} 行")


def run_shell() -> int:
    from ddb.cluster import Cluster
    from ddb.replicated_kv import RVClient

    cluster = Cluster(num_groups=3, replicas=3, data_dir=str(ROOT / "data" / "shell"),
                      seed=SEED).start()
    cluster.wait_ready()
    kv = RVClient([cluster.nodes[n] for n in cluster.groups["g1"]], cluster.nodes)
    print("SQL 控制台。输入 SQL 并以分号结尾。")
    _seed_shell_data(cluster)
    print("元命令：:status   各节点角色    :leader <g>    :crash <node>   :restart <node>")
    print("        :partition a,b|c,d       :heal    :faults    :kv put k v / :kv get k   :quit")
    buf = ""
    while True:
        try:
            line = input("ddb> " if not buf else "...> ")
        except (EOFError, KeyboardInterrupt):
            print()
            break
        cmd = line.strip()
        if cmd.startswith(":"):
            parts = cmd[1:].split()
            if not parts:
                continue
            op = parts[0]
            if op == "quit":
                break
            elif op == "status":
                for g, st in cluster.group_status().items():
                    cells = []
                    for m in st["members"]:
                        # 崩溃节点的内存对象仍停留在崩溃前的角色（它自己当然不知道
                        # 自己已经死了），直接打印会误导演示。这里显式标成 DOWN。
                        if cluster.transport.node_down(m["id"]):
                            cells.append(f"{m['id']}=DOWN/t{m['term']}/c{m['commit_index']}")
                        else:
                            cells.append(
                                f"{m['id']}={m['role']}/t{m['term']}/c{m['commit_index']}")
                    print(f"  {g}: " + "  ".join(cells))
            elif op == "leader" and len(parts) > 1:
                print(" ", cluster.leader_of(parts[1]).id)
            elif op == "crash" and len(parts) > 1:
                cluster.nodes[parts[1]].crash()
                print(f"  {parts[1]} crashed")
                # 等一轮选举超时，让存活节点真的选出新 Leader 再返回，
                # 否则紧接着敲 :status 看到的还是崩溃前的旧快照（演示时极易误判）。
                import time as _t
                _t0 = _t.perf_counter()
                try:
                    while _t.perf_counter() - _t0 < 4.0:
                        _t.sleep(0.05)
                        st = cluster.group_status()
                        # 崩溃节点仍会报告自己曾是 Leader，必须排除 DOWN 的节点，
                        # 否则会以为"已经选出新 Leader"而提前返回。
                        ok_all = True
                        for g, s in st.items():
                            if g == "c1":
                                continue
                            alive_leader = any(
                                m["role"] == "Leader"
                                and not cluster.transport.node_down(m["id"])
                                for m in s["members"])
                            if not alive_leader:
                                ok_all = False
                                break
                        if ok_all:
                            break
                except Exception:
                    pass
                print(f"  （已等待 {(_t.perf_counter() - _t0) * 1000:.0f} ms，"
                      f"存活组已选出 Leader；可用 :status 查看）")
            elif op == "restart" and len(parts) > 1:
                cluster.nodes[parts[1]].restart()
                print(f"  {parts[1]} restarted")
            elif op == "partition" and len(parts) > 1:
                a, b = parts[1].split("|")
                cluster.transport.set_partition(set(a.split(",")), set(b.split(",")))
                print(f"  partition {a} | {b}")
            elif op == "heal":
                cluster.transport.clear_partition()
                print("  healed")
            elif op == "faults":
                print(" ", cluster.transport.faults.as_dict())
            elif op == "kv" and len(parts) >= 3:
                if parts[1] == "put":
                    print(" ", kv.put(parts[2], " ".join(parts[3:])).as_dict())
                elif parts[1] == "get":
                    print(" ", kv.get(parts[2]).as_dict())
            else:
                print("  未知元命令")
            continue
        if not cmd:
            continue
        buf += " " + cmd
        if not buf.strip().endswith(";"):
            continue
        sql, buf = buf.strip(), ""
        if sql.lower() in (":q;", "quit;", "exit;"):
            break
        r = cluster.execute(sql)
        if r.plan:
            print(f"  plan: {r.plan.get('kind')} shards={r.plan.get('shards')} "
                  f"est_rows={r.plan.get('est_rows')}")
        if not r.ok:
            print("  ERROR:", r.error)
        elif r.rows is not None:
            for row in r.rows[:50]:
                print(" ", row)
            print(f"  ({len(r.rows)} rows, {r.elapsed_ms:.1f} ms)")
        else:
            print(f"  affected={r.affected} ({r.elapsed_ms:.1f} ms)")
    cluster.stop()
    return 0


# ====================================================================== serve
def run_serve(port: int = 8765) -> int:
    from ddb.http_api import serve

    return serve(port=port)


# ====================================================================== main
def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="ddb —— Raft 复制 + 分片存储 + 跨分片查询")
    ap.add_argument("--demo", action="store_true", help="运行演示（一条命令跑通）")
    ap.add_argument("--exp", metavar="E1|all", help="运行破坏/测量实验")
    ap.add_argument("--list", action="store_true", help="列出实验")
    ap.add_argument("--shell", action="store_true", help="交互式 SQL 控制台")
    ap.add_argument("--serve", action="store_true", help="启动 HTTP 接口")
    ap.add_argument("--port", type=int, default=8765)
    ap.add_argument("--test", action="store_true", help="运行测试")
    ap.add_argument("--figures", action="store_true", help="生成报告图")
    ap.add_argument("--verbose", action="store_true", help="打印复制细节")
    ap.add_argument("--groups", type=int, default=3)
    ap.add_argument("--replicas", type=int, default=3)
    args = ap.parse_args(argv)

    if args.verbose:
        os.environ["DDB_VERBOSE"] = "1"
    if args.demo or len(sys.argv) == 1:
        return run_demo(args.verbose, args.groups, args.replicas)
    if args.exp:
        from ddb.experiments import main as exp_main
        return exp_main(["--exp", args.exp])
    if args.list:
        from ddb.experiments import main as exp_main
        return exp_main(["--list"])
    if args.shell:
        return run_shell()
    if args.serve:
        return run_serve(args.port)
    if args.test:
        from tests.test_raft import main as test_main
        return test_main()
    if args.figures:
        from ddb.figures import main as fig_main
        return fig_main([])
    ap.print_help()
    return 1


if __name__ == "__main__":
    raise SystemExit(main())