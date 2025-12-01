"""实验框架：统一的证据收集、计时与结果导出。

每个实验产出一个目录 evidence/E<n>_<name>/：
    command.txt    复现命令（别人照抄就能跑）
    meta.txt       时间戳、机器、Python 版本、随机种子、注入参数
    output.log     完整原始输出（stdout+stderr）
    result.json    结构化结果（报告里的每个数字都从它读）
    *.csv          表格数据（图与表的数据源）

判定标准（criterion）在实验**运行前**写死在本函数里，事后不改。
"""

from __future__ import annotations

import json
import os
import platform
import socket
import sys
import time
import traceback
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

SEED = 20261026
ROOT = Path(__file__).resolve().parent.parent
EVIDENCE = ROOT / "evidence"


class Tee:
    """同时写 stdout 与文件，保证 output.log 与终端一致。"""

    def __init__(self, path: Path):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.f = open(path, "w", encoding="utf-8", buffering=1)
        self.stdout = sys.stdout

    def write(self, s: str) -> None:
        self.stdout.write(s)
        self.f.write(s)

    def flush(self) -> None:
        self.stdout.flush()
        self.f.flush()

    def close(self) -> None:
        self.f.close()


def machine_info() -> dict:
    import subprocess

    cpu = platform.processor()
    try:
        out = subprocess.run(
            ["powershell", "-NoProfile", "-Command",
             "(Get-CimInstance Win32_Processor).Name"],
            capture_output=True, text=True, timeout=20)
        cpu = out.stdout.strip() or cpu
    except Exception:
        pass
    return {
        "host": socket.gethostname(),
        "os": f"{platform.system()} {platform.release()} ({platform.version()})",
        "cpu": cpu,
        "cpu_count": os.cpu_count(),
        "python": sys.version.split()[0],
        "python_impl": platform.python_implementation(),
        "seed": SEED,
    }


@dataclass
class ExperimentResult:
    exp_id: str
    name: str
    passed: bool | None = None
    criterion: str = ""
    data: dict = field(default_factory=dict)
    notes: list[str] = field(default_factory=list)

    def to_dict(self) -> dict:
        return {"exp_id": self.exp_id, "name": self.name, "passed": self.passed,
                "criterion": self.criterion, "data": self.data, "notes": self.notes}


class Experiment:
    """一次实验的上下文：命令、元信息、输出与结果。"""

    def __init__(self, exp_id: str, name: str, criterion: str,
                 command: str | None = None):
        self.exp_id = exp_id
        self.name = name
        self.criterion = criterion
        self.dir = EVIDENCE / f"{exp_id}_{name}"
        self.dir.mkdir(parents=True, exist_ok=True)
        self.command = command or f"python -m ddb.experiments --exp {exp_id}"
        self.result = ExperimentResult(exp_id, name, criterion=criterion)
        self._tee: Tee | None = None
        self.t_start = 0.0

    # ------------------------------------------------------------ 生命周期
    def __enter__(self) -> "Experiment":
        self._tee = Tee(self.dir / "output.log")
        sys.stdout = self._tee
        self.t_start = time.time()
        print(f"===== 实验 {self.exp_id}：{self.name} =====")
        print(f"判定标准（运行前写定）：{self.criterion}")
        print(f"开始时间：{time.strftime('%Y-%m-%d %H:%M:%S')}")
        return self

    def __exit__(self, exc_type, exc, tb) -> bool:
        duration = time.time() - self.t_start
        if exc_type is not None:
            traceback.print_exception(exc_type, exc, tb)
            self.result.passed = False
            self.result.notes.append(f"异常终止：{exc!r}")
        print(f"\n结束时间：{time.strftime('%Y-%m-%d %H:%M:%S')}，耗时 {duration:.1f} s")
        print(f"结论：{'通过' if self.result.passed else '未通过'}")
        sys.stdout = self._tee.stdout
        self._tee.close()
        (self.dir / "command.txt").write_text(
            "python " + (self.command or "") + "\n", encoding="utf-8")
        info = machine_info()
        info.update({"experiment": f"{self.exp_id}_{self.name}",
                     "started_at": time.strftime("%Y-%m-%d %H:%M:%S"),
                     "duration_s": round(duration, 2),
                     "injection_params": self.result.data.get("injection", {})})
        (self.dir / "meta.txt").write_text(
            "\n".join(f"{k}: {v}" for k, v in info.items()) + "\n", encoding="utf-8")
        payload = self.result.to_dict()
        payload["machine"] = info
        (self.dir / "result.json").write_text(
            json.dumps(payload, ensure_ascii=False, indent=2, default=str),
            encoding="utf-8")
        return False                     # 不吞异常，让 runner 也能看见

    # ------------------------------------------------------------ 便捷方法
    def log(self, *args) -> None:
        print(*args)

    def sub(self, name: str) -> Path:
        d = self.dir / name
        d.mkdir(parents=True, exist_ok=True)
        return d

    def write_csv(self, name: str, header: list[str], rows: list[list[Any]]) -> Path:
        p = self.dir / name
        with open(p, "w", encoding="utf-8") as f:
            f.write(",".join(header) + "\n")
            for r in rows:
                f.write(",".join(str(x) for x in r) + "\n")
        return p

    def write_json(self, name: str, obj: Any) -> Path:
        p = self.dir / name
        p.write_text(json.dumps(obj, ensure_ascii=False, indent=2, default=str),
                     encoding="utf-8")
        return p

    def data(self, key: str, value: Any) -> None:
        self.result.data[key] = value

    def note(self, text: str) -> None:
        print("NOTE:", text)
        self.result.notes.append(text)

    def decide(self, passed: bool) -> None:
        self.result.passed = bool(passed)