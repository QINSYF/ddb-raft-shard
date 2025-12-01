"""图表生成：用 Pillow 直接画架构图、时序图与实验数据图（不依赖 Graphviz/matplotlib）。

为什么自己画：评测环境不保证有 graphviz，matplotlib 的中文字体也不稳定。
Pillow + 系统字体（微软雅黑 / Consolas）画出的 PNG 在 Word 里缩放清晰，
且所有坐标都是代码里写死的，改一处重跑即可。

输出目录：ddb-project/figures/
    fig2_1_architecture.png     图 2-1 系统总体架构
    fig2_2_write_path.png       图 2-2 写入路径时序图
    fig2_3_failover.png         图 2-3 故障切换时序图
    fig2_4_reselect.png         图 2-4 角色状态转换 + 选举时序
    fig4_1_failpoints.png       图 4-1 破坏实验拓扑与注入点
    fig5_1_<exp>.png            各实验的数据图（由 experiments 生成的 CSV 驱动）

用法：python -m ddb.figures [--only fig2_1 ...]
"""

from __future__ import annotations

import json
import math
import sys
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

ROOT = Path(__file__).resolve().parent.parent
FIG = ROOT / "figures"
EV = ROOT / "evidence"

# 配色（浅色论文风）
INK = (34, 34, 34)
MUTED = (110, 110, 110)
GRID = (214, 218, 224)
PANEL = (248, 249, 251)
BLUE = (52, 108, 176)
BLUE_L = (214, 228, 245)
GREEN = (39, 128, 90)
GREEN_L = (214, 238, 226)
ORANGE = (198, 116, 35)
ORANGE_L = (250, 232, 208)
RED = (176, 58, 58)
RED_L = (246, 218, 218)
PURPLE = (98, 74, 158)
PURPLE_L = (228, 220, 244)
GREY_L = (236, 238, 242)

FONT_REG = "C:/Windows/Fonts/msyh.ttc"        # 微软雅黑
FONT_BOLD = "C:/Windows/Fonts/msyhbd.ttc"
FONT_MONO = "C:/Windows/Fonts/consola.ttf"
FONT_MONO_ALT = "C:/Windows/Fonts/msyh.ttc"


def font(size: int, bold: bool = False, mono: bool = False) -> ImageFont.FreeTypeFont:
    """等宽字体用于代码块：优先 Cascadia Mono，中文回退到微软雅黑（同为等宽感）。"""
    if mono:
        for path in (FONT_MONO, FONT_MONO_ALT):
            try:
                return ImageFont.truetype(path, size)
            except OSError:
                continue
        return ImageFont.load_default()
    path = FONT_BOLD if bold else FONT_REG
    try:
        return ImageFont.truetype(path, size)
    except OSError:
        return ImageFont.load_default()


class Canvas:
    """带坐标辅助方法的画布。"""

    def __init__(self, w: int, h: int, scale: int = 2):
        self.scale = scale
        self.img = Image.new("RGB", (w * scale, h * scale), "white")
        self.d = ImageDraw.Draw(self.img)
        self.w, self.h = w, h

    # ---- 基本图元（坐标用逻辑像素，内部乘 scale）
    def _s(self, v):
        return v * self.scale

    def rect(self, x, y, w, h, fill=None, outline=INK, width=1, radius=4):
        self.d.rounded_rectangle([self._s(x), self._s(y), self._s(x + w), self._s(y + h)],
                                 radius=self._s(radius), fill=fill,
                                 outline=outline, width=max(1, int(width * self.scale)))

    def line(self, x1, y1, x2, y2, color=INK, width=1, dash: int = 0):
        if dash:
            self._dashed(x1, y1, x2, y2, color, width, dash)
            return
        self.d.line([self._s(x1), self._s(y1), self._s(x2), self._s(y2)],
                    fill=color, width=max(1, int(width * self.scale)))

    def _dashed(self, x1, y1, x2, y2, color, width, dash):
        length = math.hypot(x2 - x1, y2 - y1)
        if length == 0:
            return
        ux, uy = (x2 - x1) / length, (y2 - y1) / length
        pos = 0.0
        while pos < length:
            end = min(pos + dash, length)
            self.d.line([self._s(x1 + ux * pos), self._s(y1 + uy * pos),
                         self._s(x1 + ux * end), self._s(y1 + uy * end)],
                        fill=color, width=max(1, int(width * self.scale)))
            pos = end + dash

    def arrow(self, x1, y1, x2, y2, color=INK, width=1.4, dash: int = 0, head: int = 7):
        self.line(x1, y1, x2, y2, color, width, dash)
        ang = math.atan2(y2 - y1, x2 - x1)
        for s in (+1, -1):
            a = ang + s * math.radians(26)
            self.line(x2, y2, x2 - head * math.cos(a), y2 - head * math.sin(a), color, width)

    def text(self, x, y, s, size=12, bold=False, mono=False, color=INK,
             anchor="la", max_width: int | None = None):
        f = font(size, bold, mono)
        if max_width:
            s = self._wrap(s, f, max_width)
        if mono and self._has_cjk(s) and "\n" not in s:
            self._mix_text(x, y, s, size, color, anchor)
            return
        if "\n" not in s:
            # 单行文本：Pillow 的多行 anchor 'la' 会把 y 当作行中心，这里改用手动基线
            bbox = self.d.textbbox((0, 0), s, font=f)
            w, h = bbox[2] - bbox[0], bbox[3] - bbox[1]
            nx = x - (w / 2 if anchor == "ma" else 0)
            ny = y - (h / 2 if anchor == "ma" else 0)
            self.d.text([self._s(nx), self._s(ny - bbox[1])], s, font=f, fill=color)
        else:
            lines = s.split("\n")
            widths = [self.d.textlength(line, font=f) for line in lines]
            line_h = self.d.textbbox((0, 0), "汉", font=f)[3]
            step = line_h + self._s(3)
            for i, line in enumerate(lines):
                nx = x - (widths[i] / 2 if anchor == "ma" else 0)
                self.d.text([self._s(nx), self._s(y + i * step)], line, font=f, fill=color)

    @staticmethod
    def _has_cjk(s: str) -> bool:
        return any("\u4e00" <= ch <= "\u9fff" or "\u3000" <= ch <= "\u303f"
                   or "\uff00" <= ch <= "\uffef" for ch in s)

    def _mix_text(self, x, y, s, size, color, anchor):
        """代码行里混排中文：英文用 Consolas、中文用微软雅黑，逐字符推进。"""
        f_en = font(size, mono=True)
        f_cn = font(size)
        widths, fonts = [], []
        for ch in s:
            f = f_cn if self._has_cjk(ch) else f_en
            widths.append(self.d.textlength(ch, font=f))
            fonts.append(f)
        total = sum(widths)
        cx = x - (total / 2 if anchor == "ma" else 0)
        line_h = self.d.textbbox((0, 0), "汉Ag", font=f_cn)[3]
        for ch, w, f in zip(s, widths, fonts):
            bbox = self.d.textbbox((0, 0), ch, font=f)
            self.d.text([self._s(cx), self._s(y + (line_h - (bbox[3] - bbox[1])) / 2 - bbox[1])],
                        ch, font=f, fill=color)
            cx += w

    def _wrap(self, s: str, f, max_width: int) -> str:
        out_lines = []
        for para in s.split("\n"):
            cur = ""
            for ch in para:
                if self.d.textlength(cur + ch, font=f) > self._s(max_width) and cur:
                    out_lines.append(cur)
                    cur = ch
                else:
                    cur += ch
            out_lines.append(cur)
        return "\n".join(out_lines)

    def label(self, x, y, s, size=11, color=MUTED, bold=False):
        self.text(x, y, s, size, bold, color=color)

    def save(self, path: Path, dpi_note: str = "300 dpi equivalent"):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.img.save(path, dpi=(300, 300))
        print(f"  写入 {path.relative_to(ROOT)}  ({self.img.width}x{self.img.height})")


# ====================================================================== 图 2-1
def fig_architecture() -> None:
    c = Canvas(1400, 860)
    c.text(700, 22, "图 2-1　系统总体架构",
           18, bold=True, anchor="ma")
    # ---- 客户端 ----
    c.rect(520, 66, 360, 58, fill=GREY_L)
    c.text(700, 84, "客户端 / 实验脚本", 14, bold=True, anchor="ma")
    c.text(700, 103, "SQL 文本、KV 历史记录、fault injection 调用", 10, anchor="ma", color=MUTED)
    # ---- 协调层 ----
    c.rect(120, 160, 1160, 120, fill=PANEL, outline=MUTED)
    c.text(140, 170, "协调者 Coordinator（Cluster 对象，单进程内）", 13, bold=True)
    mods = ["sqlparse  解析 SQL", "catalog  读目录(c1)", "planner  裁剪+选策略",
            "executor  执行引擎", "raftnode  组内 Raft", "transport  消息通道"]
    for idx, name in enumerate(mods):
        x = 40 + idx * 180
        c.rect(140 + x, 196, 168, 66, fill=BLUE_L, outline=BLUE)
        c.text(140 + x + 84, 222, name, 11, bold=True, anchor="ma")
    c.arrow(700, 124, 700, 158)
    # ---- 目录组 c1 ----
    c.rect(120, 306, 300, 96, fill=ORANGE_L, outline=ORANGE)
    c.text(270, 316, "目录复制组 c1（Raft×3）", 12, bold=True, anchor="ma")
    c.text(270, 336, "catalog:table / catalog:placement\n分片号→复制组 归属表", 10, anchor="ma")
    c.text(270, 378, "持久化：cluster.db 的 log_c* 表", 9, anchor="ma", color=MUTED)
    c.arrow(270, 282, 270, 304)
    # ---- 三个数据组 ----
    groups = [("g1", "分片 0", 460), ("g2", "分片 1", 660), ("g3", "分片 2", 860)]
    for g, shard, x in groups:
        c.rect(x, 306, 180, 250, fill=GREEN_L, outline=GREEN)
        c.text(x + 90, 314, f"{g}：{shard}", 12, bold=True, anchor="ma")
        for i, role in enumerate(["Leader", "Follower", "Follower"]):
            yy = 340 + i * 66
            c.rect(x + 18, yy, 144, 54, fill="white", outline=GREEN)
            c.text(x + 90, yy + 9, f"n{g[-1]}{i + 1}  {role}", 10, bold=True, anchor="ma")
            c.text(x + 90, yy + 30, "RaftLog + SQL 状态机", 9, anchor="ma", color=MUTED)
    c.arrow(560, 282, 550, 304)
    c.arrow(700, 282, 750, 304)
    c.arrow(840, 282, 950, 304)
    # ---- 持久化 ----
    c.rect(460, 600, 580, 70, fill=GREY_L, outline=MUTED)
    c.text(750, 610, "cluster.db（SQLite，WAL + synchronous=FULL）", 12, bold=True, anchor="ma")
    c.text(750, 632, "meta(node,key) · kv(node,key) · log_<node>(idx,term,cmd)　每节点一张表", 9,
           anchor="ma", color=MUTED, mono=True)
    for x in (550, 750, 950):
        c.arrow(x, 556, x, 598, dash=4)
    # ---- 消息通道 ----
    c.rect(1060, 306, 220, 96, fill=PURPLE_L, outline=PURPLE)
    c.text(1170, 314, "模拟网络 Transport", 12, bold=True, anchor="ma")
    c.text(1170, 334, "丢失·延迟·分区·重排\n时钟偏移注入", 10, anchor="ma")
    c.text(1170, 378, "每节点一个 Inbox 线程", 9, anchor="ma", color=MUTED)
    # 组间复制箭头
    c.arrow(642, 470, 660, 470, color=PURPLE)
    c.arrow(842, 470, 860, 470, color=PURPLE)
    c.text(750, 566, "组内副本通过 Transport 异步收发 AppendEntries / RequestVote", 9,
           anchor="ma", color=PURPLE)
    # ---- 图例 ----
    legend = [(BLUE_L, BLUE, "协调者模块"), (GREEN_L, GREEN, "数据复制组（分片）"),
              (ORANGE_L, ORANGE, "目录复制组"), (PURPLE_L, PURPLE, "故障注入通道"),
              (GREY_L, MUTED, "客户端 / 持久化")]
    x = 120
    for fill, line_c, name in legend:
        c.rect(x, 730, 18, 18, fill=fill, outline=line_c)
        c.text(x + 26, 731, name, 11)
        x += 210
    c.text(120, 780,
           "数据流：客户端 SQL → 解析 → 读 c1 目录（ReadIndex）→ 规划（裁剪分片 / 选 JOIN 策略）"
           "→ 组内 Leader 提交（多数派复制）→ 状态机应用 → 合并结果返回。",
           10, color=MUTED)
    c.text(120, 800,
           "单点说明：协调者在集群进程内，不是复制组——它无状态，崩溃后重启即可从 c1 目录恢复"
           "（已知失效边界 L1）；每个数据组与 c1 都是复制组，可容忍 1 个副本崩溃。",
           10, color=MUTED)
    c.save(FIG / "fig2_1_architecture.png")


# ====================================================================== 图 2-2
def fig_write_path() -> None:
    """写入路径时序图（与 raftnode.propose / on_append_entries / advance_commit 对应）。"""
    c = Canvas(1160, 900)
    c.text(580, 20, "图 2-2　一次 INSERT 的写入路径时序（客户端 → Leader → Follower → 状态机）",
           16, bold=True, anchor="ma")
    actors = [("Client", 120), ("Leader n11", 380), ("Follower n12", 660), ("Follower n13", 900)]
    top, bottom = 96, 760
    for name, x in actors:
        c.rect(x - 92, top - 44, 184, 38, fill=GREY_L if name == "Client" else BLUE_L, outline=INK)
        c.text(x, top - 25, name, 12, bold=True, anchor="ma")
        c.line(x, top - 6, x, bottom, color=MUTED, dash=5)
    xs = dict((a, x) for a, x in actors)
    y = 130

    def arrow_row(t, a, b, text, color=INK, dash=0):
        nonlocal y
        c.text(24, y - 6, t, 11, bold=True, mono=True, color=BLUE)
        c.arrow(xs[a] + (10 if xs[b] > xs[a] else -10), y,
                xs[b] + (-10 if xs[b] > xs[a] else 10), y, color=color, dash=dash)
        c.text((xs[a] + xs[b]) / 2, y - 17, text, 10, anchor="ma", max_width=abs(xs[b] - xs[a]) - 40)
        y += 74

    def self_row(t, a, text, color=BLUE):
        nonlocal y
        c.text(24, y - 6, t, 11, bold=True, mono=True, color=BLUE)
        x = xs[a]
        c.line(x + 8, y, x + 76, y, color=color)
        c.arrow(x + 76, y, x + 76, y + 26, color=color)
        c.line(x + 76, y + 26, x + 14, y + 26, color=color)
        c.arrow(x + 14, y + 26, x + 14, y + 4, color=color)
        y += 66
        return y

    arrow_row("t0", "Client", "Leader n11", "execute(sql) → parse → plan → propose(cmd)")
    y_saved = y
    # 自环（Leader 本地追加日志）
    c.text(24, y - 6, "t1", 11, bold=True, mono=True, color=BLUE)
    c.line(390, y, 470, y, color=BLUE)
    c.arrow(470, y, 470, y + 24, color=BLUE)
    c.line(470, y + 24, 394, y + 24, color=BLUE)
    c.arrow(394, y + 24, 394, y + 4, color=BLUE)
    c.text(482, y - 6, "append_command(term, cmd)：先落盘（index=N）", 10, max_width=290)
    y += 66
    arrow_row("t2", "Leader n11", "Follower n12", "AppendEntries(prevIndex=N-1, entries=[N])")
    arrow_row("t2", "Leader n11", "Follower n13", "AppendEntries(prevIndex=N-1, entries=[N])")
    arrow_row("t3", "Follower n12", "Leader n11", "Reply{success, matchIndex=N}", MUTED, 4)
    arrow_row("t3", "Follower n13", "Leader n11", "Reply{success, matchIndex=N}", MUTED, 4)
    c.text(24, y - 6, "t4", 11, bold=True, mono=True, color=BLUE)
    c.text(60, y - 6, "多数派（Leader + 1 ≥ ⌈(n+1)/2⌉）→ advance_commit()：commit_index = N", 10,
           color=GREEN)
    y += 50
    arrow_row("t5", "Leader n11", "Follower n12", "AppendEntries(leader_commit=N) 心跳传播提交点")
    c.text(24, y - 6, "t6", 11, bold=True, mono=True, color=BLUE)
    c.text(60, y - 6, "Leader 与 Follower 各自 apply(PUT_ROWS) → KVStateMachine 写 kv 表", 10, color=GREEN)
    y += 50
    arrow_row("t7", "Leader n11", "Client", "Result{ok, affected}（此时写入才算被确认）", MUTED, 4)
    # 说明框
    c.rect(24, 792, 540, 96, fill=ORANGE_L, outline=ORANGE)
    c.text(34, 798, "提交规则（raftlog.advance_commit）", 11, bold=True)
    c.text(34, 818,
           "for n in 尾部..commit_index:\n"
           "    if entry.term != current_term: break\n"
           "    多数派 match≥n → commit=n（旧任期条目随之间接提交）",
           9, max_width=520)
    c.rect(590, 792, 546, 96, fill=GREEN_L, outline=GREEN)
    c.text(600, 798, "持久化与崩溃边界", 11, bold=True)
    c.text(600, 816,
           "t1 先落盘再广播（synchronous=FULL）；t7 之前崩溃 → 客户端收到超时，\n"
           "条目可能被提交也可能没有（调用方可重试）；t7 之后崩溃 → 已确认写入\n"
           "必在多数派磁盘上，新 Leader 一定包含它。",
           9, max_width=530)
    c.save(FIG / "fig2_2_write_path.png")


# ====================================================================== 图 2-3
def fig_failover() -> None:
    """Leader 崩溃 → 重新选举 → 新 Leader 可用 的时序（对应 E1/E2）。"""
    c = Canvas(1400, 880)
    c.text(700, 20, "图 2-3　Leader 崩溃后的故障切换时序（5 副本组，对应 E1 实验）",
           17, bold=True, anchor="ma")
    actors = [("Client", 120), ("Leader n11", 380), ("n12", 620), ("n13", 860), ("n14/n15", 1130)]
    top, bottom = 92, 840
    for name, x in actors:
        c.rect(x - 90, top - 46, 180, 40, fill=GREY_L if "Client" in name else BLUE_L, outline=INK)
        c.text(x, top - 36, name, 13, bold=True, anchor="ma")
        c.line(x, top - 4, x, bottom, color=MUTED, dash=5)
    xs = dict((a, x) for a, x in actors)
    y = 120

    def msg(t, a, b, text, color=INK, dash=0, up=-22):
        nonlocal y
        c.text(26, y - 8, t, 11, bold=True, mono=True, color=BLUE)
        c.arrow(xs[a] + (12 if xs[b] > xs[a] else -12), y,
                xs[b] + (-12 if xs[b] > xs[a] else 12), y, color=color, dash=dash)
        c.text((xs[a] + xs[b]) / 2, y + up, text, 10, anchor="ma",
               max_width=abs(xs[b] - xs[a]) - 30)
        y += 70

    msgs = [
        ("t0", "Client", "Leader n11", "put(k, v) —— 已提交并确认", INK, 0),
        ("t1", "Leader n11", "Leader n11", "kill -9（进程崩溃，收件箱关闭）", RED, 0),
        ("t2", "n12", "n13", "选举超时到期 → RequestVote(term+1)", ORANGE, 5),
        ("t3", "n13", "n12", "GrantVote", MUTED, 5),
        ("t4", "n12", "n14/n15", "RequestVote → 多数派票 (3/5)", ORANGE, 5),
        ("t5", "n12", "n12", "become_leader：nextIndex=last+1，追加 NOOP", GREEN, 0),
        ("t6", "n12", "n13", "AppendEntries(NOOP, term=2)", GREEN, 0),
        ("t7", "n12", "n12", "commit_index 推进（NOOP 为当前任期）", GREEN, 0),
        ("t8", "Client", "n12", "get(k) → 读到 v（不丢）", INK, 0),
    ]
    for m in msgs:
        a, b = m[1], m[2]
        if a == b:
            c.text(26, y - 8, m[0], 11, bold=True, mono=True, color=BLUE)
            c.arrow(xs[a] + 6, y, xs[a] + 80, y - 8, color=m[4])
            c.arrow(xs[a] + 80, y - 8, xs[a] + 14, y - 30, color=m[4])
            c.text(xs[a] + 92, y - 34, m[3], 10, max_width=300)
            y += 70
        else:
            msg(m[0], a, b, m[3], m[4], m[5], up=(-26 if m[0] in ("t3",) else -22))
    # 标注
    c.rect(40, 690, 620, 120, fill=ORANGE_L, outline=ORANGE)
    c.text(52, 698, "判定标准（E1，实验前写定）", 12, bold=True)
    c.text(52, 720,
           "① 从 kill 到新 Leader 提交完 NOOP（commit≥last）< 3 s；\n"
           "② 崩溃前已确认的 200 条写入，崩溃后逐条读回，值 100% 一致；\n"
           "③ 被杀的 n11 重启后，通过 AppendEntries 追平日志，指纹与 Leader 相同。",
           10, max_width=600)
    c.rect(700, 690, 660, 120, fill=GREEN_L, outline=GREEN)
    c.text(712, 698, "为什么不会丢已提交的写？（Raft 的两个不变量）", 12, bold=True)
    c.text(712, 720,
           "① 已提交 = 多数派持久化：新 Leader 必须包含所有已提交条目（选举限制 last_term/last_index 比较）；\n"
           "② 只能提交当前任期条目：新 Leader 先提交 NOOP，再顺带提交旧任期条目，避免幽灵提交。",
           10, max_width=630)
    c.save(FIG / "fig2_3_failover.png")


# ====================================================================== 图 2-4
def fig_state_machine() -> None:
    """角色状态转换 + 一次选举的时序。"""
    c = Canvas(1360, 800)
    c.text(680, 20, "图 2-4　Raft 角色状态转换（左）与一次选举的消息时序（右）",
           16, bold=True, anchor="ma")
    # ---------------- 左：状态图
    nodes = {"Follower": (270, 250), "Candidate": (270, 500), "Leader": (560, 380)}
    colors = {"Follower": (GREY_L, MUTED), "Candidate": (ORANGE_L, ORANGE),
              "Leader": (GREEN_L, GREEN)}
    r = 74
    for name, (x, y) in nodes.items():
        fill, line_c = colors[name]
        c.d.ellipse([c._s(x - r), c._s(y - r), c._s(x + r), c._s(y + r)],
                    fill=fill, outline=line_c, width=c._s(2))
        c.text(x, y - 12, name, 14, bold=True, anchor="ma")
        if name == "Follower":
            c.text(x, y + 10, "（默认状态）", 9, anchor="ma", color=MUTED)
    c.arrow(300, 322, 300, 424, color=ORANGE)
    c.text(312, 352, "选举超时", 10, color=ORANGE)
    c.text(312, 370, "[T, 2T) 随机", 9, color=ORANGE)
    c.arrow(512, 424, 344, 490, color=GREEN)
    c.text(420, 480, "收到多数票", 10, color=GREEN)
    c.arrow(208, 430, 208, 330, color=MUTED, dash=5)
    c.text(30, 372, "发现同/更高任期", 9, color=MUTED)
    c.text(30, 388, "或收到 Leader 心跳", 9, color=MUTED)
    c.arrow(500, 330, 330, 208, color=RED, dash=5)
    c.text(430, 250, "发现更高任期", 9, color=RED)
    c.text(270, 612, "每次重试重新采样 [T, 2T)：T = 250 ms，避免同时超时瓜分选票", 9,
           anchor="ma", color=MUTED)
    c.text(270, 632, "voted_for 先落盘再发 RequestVote：同一任期只投一票", 9,
           anchor="ma", color=MUTED)
    # ---------------- 右：选举时序
    ax = [830, 1040, 1250]
    names = ["n11", "n12", "n13"]
    for name, x in zip(names, ax):
        c.rect(x - 70, 96, 140, 34, fill=BLUE_L, outline=BLUE)
        c.text(x, 106, name, 12, bold=True, anchor="ma")
        c.line(x, 132, x, 500, color=MUTED, dash=4)
    seq = [(196, 0, 1, "RequestVote(term=2, last=..)", INK, 0),
           (236, 0, 2, "RequestVote(term=2, last=..)", INK, 0),
           (300, 1, 0, "VoteReply{success}", MUTED, 4),
           (340, 2, 0, "VoteReply{success}", MUTED, 4),
           (430, 0, 1, "AppendEntries(NOOP)", GREEN, 0),
           (470, 0, 2, "AppendEntries(NOOP)", GREEN, 0)]
    for yy, a, b, text, color, dash in seq:
        c.arrow(ax[a] + (10 if ax[b] > ax[a] else -10), yy,
                ax[b] + (-10 if ax[b] > ax[a] else 10), yy, color=color, dash=dash)
        c.text((ax[a] + ax[b]) / 2, yy - 16, text, 9, anchor="ma",
               max_width=abs(ax[b] - ax[a]) - 24)
    c.text(1040, 520, "2/3 票 → n11 成为 Leader（term=2）；旧任期 1 的条目此刻才随 NOOP 间接提交",
           10, color=GREEN, anchor="ma")
    c.rect(700, 600, 620, 140, fill=PANEL, outline=MUTED)
    c.text(710, 606, "关键判断（与 raftnode.py 函数一一对应）", 10, bold=True)
    c.text(710, 626,
           "start_election()      term+=1，持久化 voted_for=self，然后并行拉票\n"
           "on_request_vote()     grant = voted_for ∈ {None, 候选人} 且候选日志\n"
           "                      (last_term, last_index) ≥ 本节点的\n"
           "on_vote_reply()       votes ∪ {x}；|votes| ≥ majority → become_leader()\n"
           "become_leader()       nextIndex=last+1，matchIndex=0，追加 NOOP",
           9, max_width=600)
    c.save(FIG / "fig2_4_state_machine.png")


# ====================================================================== 图 4-1
def fig_failpoints() -> None:
    c = Canvas(1400, 720)
    c.text(700, 20, "图 4-1　破坏实验拓扑与注入点（5 副本组；红色为注入点，编号对应表 4-3）",
           17, bold=True, anchor="ma")
    # 客户端
    c.rect(60, 90, 190, 70, fill=GREY_L)
    c.text(155, 100, "客户端", 13, bold=True, anchor="ma")
    c.text(155, 122, "RVClient / SQL", 10, anchor="ma", color=MUTED)
    # 五个节点
    pos = [("n11 (Leader)", 300, 90), ("n12", 300, 250), ("n13", 300, 410),
           ("n14", 720, 90), ("n15", 720, 410)]
    for name, x, y in pos:
        fill = GREEN_L if "Leader" in name else BLUE_L
        line_c = GREEN if "Leader" in name else BLUE
        c.rect(x, y, 200, 74, fill=fill, outline=line_c)
        c.text(x + 100, y + 14, name, 12, bold=True, anchor="ma")
        c.text(x + 100, y + 38, "RaftNode + Storage", 9, anchor="ma", color=MUTED)
        c.text(x + 100, y + 54, "log_n · meta · kv", 9, anchor="ma", color=MUTED, mono=True)
    c.arrow(250, 120, 298, 120)
    # 注入点
    def badge(x, y, text, color=RED):
        c.d.ellipse([c._s(x - 20), c._s(y - 20), c._s(x + 20), c._s(y + 20)],
                    fill=color, outline="white", width=c._s(2))
        c.text(x, y - 8, text, 11, bold=True, anchor="ma", color="white")

    badge(270, 60, "E1")
    c.text(60, 190, "E1  Leader 进程崩溃：\nInbox.close() 立即失效，\n不再处理任何消息（等价 kill -9）", 10,
           max_width=210)
    # 分区线
    c.line(640, 60, 640, 500, color=RED, width=3, dash=12)
    c.text(650, 520, "E2  网络分区 3-2：set_partition({n12,n13},{n14,n15,n11})", 10, color=RED)
    badge(640, 280, "E2")
    # 丢包
    for (x1, y1, x2, y2) in [(500, 127, 718, 127), (500, 447, 718, 447)]:
        c.line(x1, y1, x2, y2, color=ORANGE, width=1, dash=8)
    c.text(520, 100, "E5  20% 丢包：set_rule(a,b,loss=0.2) 每跳独立采样", 9, color=ORANGE)
    badge(609, 127, "E5", ORANGE)
    # 时钟偏移
    c.text(940, 100, "E4  时钟偏移：set_clock_skew(nodes, +300 ms)\n只影响 now_wall_ms()（租约判定），"
           "\n不影响单调时钟（选举超时）", 10, color=PURPLE, max_width=300)
    badge(900, 90, "E4", PURPLE)
    # 丢首条消息
    c.text(940, 250, "E3  跨任期提交：\n构造旧任期条目被 2/3 复制\n但未提交，再让新 Leader 提交", 10,
           color=PURPLE, max_width=300)
    badge(900, 250, "E3", PURPLE)
    # 底部说明
    c.rect(60, 560, 1280, 120, fill=PANEL, outline=MUTED)
    c.text(72, 568, "注入接口（全部在代码里可复现，随机种子 20261026）", 11, bold=True)
    c.text(72, 588,
           "transport.set_partition(A, B)   丢弃 A、B 之间的全部消息（对称判定，一处调用）",
           10)
    c.text(72, 610,
           "transport.set_rule(src, dst, loss=0.2, delay_ms=5, reorder=3)   丢包 / 延迟 / 重排",
           10)
    c.text(72, 632,
           "transport.set_clock_skew(node, 300)   机器墙钟 +300 ms，只影响租约判定",
           10)
    c.text(72, 654,
           "transport.drop_first_message(src, rpc)   精确丢弃某条消息，构造一致性检查失败",
           10)
    c.save(FIG / "fig4_1_failpoints.png")


REGISTRY = {
    "fig2_1": fig_architecture,
    "fig2_2": fig_write_path,
    "fig2_3": fig_failover,
    "fig2_4": fig_state_machine,
    "fig4_1": fig_failpoints,
}


def main(argv: list[str] | None = None) -> int:
    argv = argv if argv is not None else sys.argv[1:]
    only = None
    if "--only" in argv:
        i = argv.index("--only")
        only = argv[i + 1].split(",")
    FIG.mkdir(parents=True, exist_ok=True)
    for key, fn in REGISTRY.items():
        if only and key not in only:
            continue
        print(f"生成 {key} ...")
        fn()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())