"""实验数据处理：把每项实验的 CSV 画成报告用的图。

数据来源：evidence/<exp>/<*.csv>，与报告表格共用同一份数据，
因此图里的每个数字都能追溯到 evidence 目录（指导书"可追溯"要求）。

用法：python -m ddb.figcharts [--only fig4_2,fig4_3]
"""

from __future__ import annotations

import csv
import math
import sys
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

ROOT = Path(__file__).resolve().parent.parent
FIG = ROOT / "figures"
EV = ROOT / "evidence"

INK = (34, 34, 34)
MUTED = (110, 110, 110)
GRID = (220, 224, 230)
BLUE = (52, 108, 176)
GREEN = (39, 128, 90)
ORANGE = (198, 116, 35)
RED = (176, 58, 58)
PURPLE = (98, 74, 158)

FONT_REG = "C:/Windows/Fonts/msyh.ttc"
FONT_BOLD = "C:/Windows/Fonts/msyhbd.ttc"


def font(size: int, bold: bool = False) -> ImageFont.FreeTypeFont:
    try:
        return ImageFont.truetype(FONT_BOLD if bold else FONT_REG, size)
    except OSError:
        return ImageFont.load_default()


class Plot:
    """极简折线/柱状图（Pillow 实现，避免 matplotlib 中文字体问题）。"""

    def __init__(self, w=1200, h=720, scale=2, title="", xlabel="", ylabel=""):
        self.scale = scale
        self.img = Image.new("RGB", (w * scale, h * scale), "white")
        self.d = ImageDraw.Draw(self.img)
        self.w, self.h = w, h
        self.box = (110, 90, w - 60, h - 110)      # x0,y0,x1,y1
        self.title, self.xlabel, self.ylabel = title, xlabel, ylabel
        self.series: list[dict] = []
        self.xlim = None
        self.ylim = None
        self.legend_pos = "upper right"
        self.xticks = None
        self.hbars = None

    def _s(self, v):
        return int(v * self.scale)

    def add(self, xs, ys, label, color=BLUE, marker="o", dash=False, width=2.4):
        self.series.append({"xs": list(xs), "ys": list(ys), "label": label,
                            "color": color, "marker": marker, "dash": dash, "w": width})

    def add_hbar(self, labels, values, color=BLUE, label=""):
        self.hbars = {"labels": list(labels), "values": list(values),
                      "color": color, "label": label}

    def vline(self, x, label=None, color=MUTED):
        if not hasattr(self, "_vlines"):
            self._vlines = []
        self._vlines.append((x, label, color))

    # ---- 绘制
    def render(self, path: Path):
        w, h, s = self.w, self.h, self.scale
        x0, y0, x1, y1 = self.box
        # 标题
        f = font(19 * s, True)
        if self.title:
            tw = self.d.textlength(self.title, font=f)
            self.d.text([self._s(w / 2) - tw / 2, self._s(18)], self.title, font=f, fill=INK)
        if self.hbars is not None:
            self._render_hbars(path)
            return
        xs = [v for sr in self.series for v in sr["xs"]]
        ys = [v for sr in self.series for v in sr["ys"]]
        xmin, xmax = self.xlim or (min(xs), max(xs))
        ymin, ymax = self.ylim or (0, max(ys) * 1.12 if max(ys) > 0 else 1)
        if xmax == xmin:
            xmax = xmin + 1
        if ymax == ymin:
            ymax = ymin + 1

        def px(x):
            return self._s(x0 + (x - xmin) / (xmax - xmin) * (x1 - x0))

        def py(y):
            return self._s(y1 - (y - ymin) / (ymax - ymin) * (y1 - y0))

        # 网格 + 刻度
        fg = font(12 * s)
        nty = 5
        span = ymax - ymin
        fmt = ".0f" if span >= 200 else (".1f" if span >= 10 else (".2f" if span >= 1 else ".3f"))
        for i in range(nty + 1):
            yv = ymin + span * i / nty
            yy = py(yv)
            lab = format(yv, fmt)
            self.d.line([self._s(x0), yy, self._s(x1), yy], fill=GRID, width=max(1, s // 2))
            self.d.text([self._s(x0) - 8 * s - self.d.textlength(lab, font=fg), yy - 7 * s],
                        lab, font=fg, fill=MUTED)
        ticks = self.xticks or [xmin + (xmax - xmin) * i / 5 for i in range(6)]
        xspan = xmax - xmin
        xfmt = ".0f" if xspan >= 20 else (".1f" if xspan >= 2 else ".2f")
        for tv in ticks:
            xx = px(tv)
            lab = format(tv, xfmt)
            self.d.line([xx, self._s(y0), xx, self._s(y1)], fill=GRID, width=max(1, s // 2))
            self.d.text([xx - self.d.textlength(lab, font=fg) / 2, self._s(y1) + 6 * s],
                        lab, font=fg, fill=MUTED)
        # 轴
        self.d.line([self._s(x0), self._s(y0), self._s(x0), self._s(y1)], fill=INK, width=s)
        self.d.line([self._s(x0), self._s(y1), self._s(x1), self._s(y1)], fill=INK, width=s)
        # 轴标签
        fx = font(13 * s)
        tw = self.d.textlength(self.xlabel, font=fx)
        self.d.text([self._s(w / 2) - tw / 2, self._s(h - 46)], self.xlabel, font=fx, fill=INK)
        fyl = font(13 * s)
        tmp = Image.new("RGBA", (340 * s, 26 * s), (255, 255, 255, 0))
        td = ImageDraw.Draw(tmp)
        td.text((0, 0), self.ylabel, font=fyl, fill=INK)
        tmp = tmp.crop(tmp.getbbox()).rotate(90, expand=True)
        self.img.paste(tmp, (self._s(20), self._s(int(h / 2) - int(tmp.height / (2 * s)))),
                       tmp if tmp.mode == "RGBA" else None)
        # 竖线（阈值）
        for (vx, lab, col) in getattr(self, "_vlines", []):
            xx = px(vx)
            self._dashline(xx, self._s(y0), xx, self._s(y1), col)
            if lab:
                self.d.text([xx + 6 * s, self._s(y0) + 4 * s], lab, font=font(11 * s), fill=col)
        # 曲线
        for sr in self.series:
            pts = [(px(x), py(y)) for x, y in zip(sr["xs"], sr["ys"])]
            if sr["dash"]:
                for (ax_, ay_), (bx_, by_) in zip(pts, pts[1:]):
                    self._dashline(ax_, ay_, bx_, by_, sr["color"], sr["w"] * s)
            else:
                self.d.line(pts, fill=sr["color"], width=int(sr["w"] * s))
            for (ax_, ay_) in pts:
                r = 4 * s
                self.d.ellipse([ax_ - r, ay_ - r, ax_ + r, ay_ + r], fill="white",
                               outline=sr["color"], width=int(1.6 * s))
        # 图例
        self._legend(font(12 * s))
        self.img.save(path, dpi=(300, 300))
        print(f"  写入 {path.relative_to(ROOT)}")

    def _dashline(self, x1, y1, x2, y2, color, width=2, dash=8):
        length = math.hypot(x2 - x1, y2 - y1)
        if length == 0:
            return
        ux, uy = (x2 - x1) / length, (y2 - y1) / length
        pos = 0.0
        while pos < length:
            end = min(pos + dash * self.scale, length)
            self.d.line([x1 + ux * pos, y1 + uy * pos, x1 + ux * end, y1 + uy * end],
                        fill=color, width=width)
            pos = end + dash * self.scale

    def _legend(self, f):
        x1, y0 = self.box[2], self.box[1]
        y = y0 + 14 * self.scale
        for sr in self.series:
            if not sr["label"]:
                continue
            tw = self.d.textlength(sr["label"], font=f)
            x = x1 - tw - 40 * self.scale
            self.d.line([x, y + 8 * self.scale, x + 24 * self.scale, y + 8 * self.scale],
                        fill=sr["color"], width=int(2.4 * self.scale))
            self.d.text([x + 30 * self.scale, y], sr["label"], font=f, fill=INK)
            y += 22 * self.scale

    def _render_hbars(self, path: Path):
        w, h, s = self.w, self.h, self.scale
        x0, y0, x1, y1 = self.box
        labels, vals = self.hbars["labels"], self.hbars["values"]
        vmax = max(vals) if vals else 1
        n = len(labels)
        bh = (y1 - y0) / max(n, 1) * 0.62
        gap = (y1 - y0) / max(n, 1)
        f = font(11 * s)
        for i, (lab, v) in enumerate(zip(labels, vals)):
            yy = y0 + gap * i + (gap - bh) / 2
            bw = (x1 - x0 - 260) * v / vmax
            self.d.rectangle([self._s(x0 + 250), self._s(yy), self._s(x0 + 250 + bw), self._s(yy + bh)],
                             fill=self.hbars["color"])
            self.d.text([self._s(x0 + 240) - self.d.textlength(lab, font=f), self._s(yy + bh * 0.2)],
                        lab, font=f, fill=INK)
            self.d.text([self._s(x0 + 258 + bw), self._s(yy + bh * 0.2)],
                        f"{v:,.2f}", font=f, fill=INK)
        self.d.line([self._s(x0 + 250), self._s(y0), self._s(x0 + 250), self._s(y1)],
                    fill=INK, width=s)
        self.img.save(path, dpi=(300, 300))
        print(f"  写入 {path.relative_to(ROOT)}")


def read_csv(rel: str) -> list[dict]:
    p = EV / rel
    if not p.exists():
        return []
    with open(p, encoding="utf-8") as f:
        return list(csv.DictReader(f))


def num(v, default=0.0):
    try:
        return float(v)
    except (TypeError, ValueError):
        return default


REGISTRY: dict = {}


def figure(name):
    def deco(fn):
        REGISTRY[name] = fn
        return fn
    return deco


def main(argv=None):
    argv = argv if argv is not None else sys.argv[1:]
    only = None
    if "--only" in argv:
        only = argv[argv.index("--only") + 1].split(",")
    FIG.mkdir(parents=True, exist_ok=True)
    made = 0
    for name, fn in REGISTRY.items():
        if only and name not in only:
            continue
        try:
            fn()
            made += 1
        except Exception as e:
            print(f"  跳过 {name}: {type(e).__name__}: {e}")
    print(f"完成 {made} 张")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())