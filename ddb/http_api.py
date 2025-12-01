"""HTTP 接口：把集群包成 REST 服务，便于用 curl / 浏览器演示与录屏。

    POST /sql        {"sql": "SELECT ..."}        执行 SQL，返回 JSON
    GET  /status                                   各组 Leader / 任期 / 提交点
    GET  /kv/<key>                                 线性一致读（ReadIndex）
    PUT  /kv/<key>  {"value": "..."}               写
    POST /faults     {"action": "crash", "node": "n11"} 等故障注入
    GET  /metrics                                  消息计数 / 传输行数

只用标准库 http.server，不引入 Web 框架，保证"零依赖一键启动"。
"""

from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlparse

from .cluster import Cluster
from .replicated_kv import RVClient

STATE: dict = {}


def _cluster() -> Cluster:
    if "cluster" not in STATE:
        c = Cluster(num_groups=3, replicas=3,
                    data_dir="data/http", seed=20261026).start()
        c.wait_ready()
        STATE["cluster"] = c
        STATE["kv"] = RVClient([c.nodes[n] for n in c.groups["g1"]], c.nodes)
    return STATE["cluster"]


class Handler(BaseHTTPRequestHandler):
    server_version = "ddb/1.0"

    # ------------------------------------------------------------ 工具
    def _json(self, code: int, obj) -> None:
        body = json.dumps(obj, ensure_ascii=False, indent=2, default=str).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _body(self) -> dict:
        n = int(self.headers.get("Content-Length") or 0)
        if not n:
            return {}
        try:
            return json.loads(self.rfile.read(n).decode("utf-8"))
        except json.JSONDecodeError:
            return {}

    def log_message(self, fmt, *args):        # 安静一点，演示时只看自己的输出
        print(f"[http] {self.address_string()} {fmt % args}")

    # ------------------------------------------------------------ 路由
    def do_GET(self) -> None:
        path = urlparse(self.path).path
        c = _cluster()
        if path == "/status":
            self._json(200, c.group_status())
        elif path == "/metrics":
            self._json(200, {"transport": c.transport.faults.as_dict(),
                             "transfer": c.counter.as_dict(),
                             "latency": c.transport.latency_histogram()})
        elif path.startswith("/kv/"):
            self._json(200, STATE["kv"].get(unquote(path[4:])).as_dict())
        elif path == "/":
            self._json(200, {"service": "ddb", "endpoints": [
                "POST /sql", "GET /status", "GET /metrics",
                "GET /kv/<key>", "PUT /kv/<key>", "POST /faults"]})
        else:
            self._json(404, {"error": "not found"})

    def do_PUT(self) -> None:
        path = urlparse(self.path).path
        if path.startswith("/kv/"):
            body = self._body()
            key = unquote(path[4:])
            r = STATE["kv"].put(key, body.get("value"))
            self._json(200 if r.ok else 503, r.as_dict())
        else:
            self._json(404, {"error": "not found"})

    def do_POST(self) -> None:
        path = urlparse(self.path).path
        c = _cluster()
        body = self._body()
        if path == "/sql":
            sql = body.get("sql", "")
            r = c.execute(sql)
            self._json(200 if r.ok else 400, r.as_dict())
        elif path == "/faults":
            action = body.get("action")
            try:
                if action == "crash":
                    c.nodes[body["node"]].crash()
                elif action == "restart":
                    c.nodes[body["node"]].restart()
                elif action == "partition":
                    c.transport.set_partition(set(body["a"]), set(body["b"]))
                elif action == "heal":
                    c.transport.clear_partition()
                elif action == "loss":
                    for a in c.nodes:
                        for b in c.nodes:
                            if a != b:
                                c.transport.set_rule(a, b, loss=float(body.get("loss", 0.2)))
                elif action == "skew":
                    c.transport.set_clock_skew(body["node"], float(body.get("ms", 300)))
                else:
                    self._json(400, {"error": f"unknown action {action}"})
                    return
                self._json(200, {"action": action, "faults": c.transport.faults.as_dict()})
            except Exception as e:                      # noqa: BLE001
                self._json(400, {"error": str(e)})
        else:
            self._json(404, {"error": "not found"})


def serve(port: int = 8765) -> int:
    _cluster()
    srv = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    print(f"ddb HTTP 接口已启动：http://127.0.0.1:{port}/")
    print("示例：curl -s -X POST http://127.0.0.1:%d/sql -d '{\"sql\":\"SELECT 1\"}'" % port)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        print("\n停止服务")
    finally:
        srv.server_close()
        STATE["cluster"].stop()
    return 0