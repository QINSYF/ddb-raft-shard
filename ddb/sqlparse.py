"""最小 SQL 子集：词法 + 递归下降语法。

    CREATE TABLE orders (id INT, user_id INT, amount INT, PRIMARY KEY (id))
        SHARD BY user_id USING hash 3;
    INSERT INTO orders (id, user_id, amount) VALUES (1, 7, 100), (2, 9, 50);
    UPDATE orders SET amount = amount + 5 WHERE id = 1;
    DELETE FROM orders WHERE id = 2;
    SELECT c.name, SUM(o.amount) AS total
      FROM orders o JOIN customers c ON o.user_id = c.id
     WHERE o.amount > 10 GROUP BY c.name ORDER BY total DESC LIMIT 5;
    EXPLAIN SELECT ...;

范围（非目标）：WHERE 只支持 AND 连接的合取式（含 IN / IS [NOT] NULL），
不支持 OR 与布尔组合；JOIN 只支持两表等值连接；字面量只有整数、小数、
单引号字符串与 NULL。

注意：关键字判断只在"允许出现关键字的位置"做，列名（如 name）不做关键字过滤。
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any


class SqlError(Exception):
    pass


AGG_FUNCS = {"SUM", "COUNT", "AVG", "MIN", "MAX"}
CMP_OPS = {"=", "<>", "!=", ">", ">=", "<", "<="}


# ====================================================================== AST
@dataclass
class Col:
    name: str
    table: str | None = None

    def __str__(self) -> str:
        return f"{self.table}.{self.name}" if self.table else self.name


@dataclass
class Lit:
    value: Any

    def __str__(self) -> str:
        return repr(self.value)


@dataclass
class Agg:
    func: str
    arg: Col | None = None

    def __str__(self) -> str:
        return f"{self.func}({self.arg or '*'})"


@dataclass
class Arith:
    col: Col
    op: str
    value: Any


@dataclass
class Cond:
    left: Any
    op: str
    right: Any = None
    kind: str = "cmp"          # cmp / in / is_null

    def __str__(self) -> str:
        if self.kind == "in":
            return f"{self.left} IN {self.right}"
        if self.kind == "is_null":
            return f"{self.left} {self.op} NULL"
        return f"{self.left} {self.op} {self.right}"


@dataclass
class SelectItem:
    expr: Any
    alias: str | None = None

    def out_name(self) -> str:
        return self.alias or str(self.expr)


@dataclass
class CreateTable:
    table: str
    columns: list[str]
    types: dict[str, str]
    pk: str
    shard_key: str
    strategy: str
    num_shards: int | None


@dataclass
class Insert:
    table: str
    columns: list[str]
    rows: list[list[Any]]


@dataclass
class Update:
    table: str
    sets: list[tuple[str, Any]]
    where: list[Cond] = field(default_factory=list)


@dataclass
class Delete:
    table: str
    where: list[Cond] = field(default_factory=list)


@dataclass
class Join:
    table: str
    left: Col
    right: Col
    alias: str | None = None      # 右表别名，如 JOIN orders o ON o.cid = ...


@dataclass
class Select:
    items: list[SelectItem]
    table: str
    alias: str | None = None      # 主表别名，如 FROM customers c ...
    where: list[Cond] = field(default_factory=list)
    join: Join | None = None
    group_by: list[Col] = field(default_factory=list)
    order_by: list[tuple[Any, str]] = field(default_factory=list)
    limit: int | None = None
    explain: bool = False


# ====================================================================== 词法
_TOK = re.compile(r"""
    (?P<ws>\s+)
  | (?P<str>'(?:[^']|'')*')
  | (?P<num>\d+(?:\.\d+)?)
  | (?P<ident>[A-Za-z_][A-Za-z0-9_]*)
  | (?P<op><=|>=|<>|!=|=|<|>|\(|\)|,|\.|\+|-|\*)
""", re.VERBOSE)

# 允许作为"列名/别名"的标识符关键字需要避开；但 WHERE/ORDER 等处在收集完
# 表达式后才发现，因此这里只屏蔽那些绝不可能成为列名的词。
NEVER_COLUMN = {"AND", "FROM", "WHERE", "GROUP", "ORDER", "LIMIT", "JOIN", "ON",
                "VALUES", "SET", "INTO", "BY", "USING", "SHARD", "KEY", "PRIMARY",
                "TABLE", "IS", "IN", "NOT", "NULL", "ASC", "DESC", "AS", "CREATE",
                "INSERT", "UPDATE", "DELETE", "SELECT", "EXPLAIN", "SUM", "COUNT",
                "AVG", "MIN", "MAX", "UNION", "HAVING"}


def tokenize(sql: str) -> list[tuple[str, str]]:
    text = sql.strip()
    if text.endswith(";"):
        text = text[:-1]
    out: list[tuple[str, str]] = []
    pos = 0
    while pos < len(text):
        m = _TOK.match(text, pos)
        if not m:
            raise SqlError(f"无法识别的字符：{text[pos:pos + 12]!r}")
        pos = m.end()
        if m.lastgroup != "ws":
            out.append((m.lastgroup, m.group()))
    return out


class _P:
    def __init__(self, sql: str):
        self.toks = tokenize(sql)
        self.i = 0

    def peek(self, k: int = 0) -> tuple[str, str] | None:
        j = self.i + k
        return self.toks[j] if j < len(self.toks) else None

    def at_end(self) -> bool:
        return self.i >= len(self.toks)

    def is_kw(self, *words: str) -> bool:
        t = self.peek()
        return t is not None and t[0] == "ident" and t[1].upper() in words

    def eat_kw(self, *words: str) -> bool:
        if self.is_kw(*words):
            self.i += 1
            return True
        return False

    def need_kw(self, word: str) -> None:
        if not self.eat_kw(word):
            raise SqlError(f"期望 {word}，实际 {self.peek()}")

    def eat_op(self, op: str) -> bool:
        t = self.peek()
        if t is not None and t[0] == "op" and t[1] == op:
            self.i += 1
            return True
        return False

    def need_op(self, op: str) -> None:
        if not self.eat_op(op):
            raise SqlError(f"期望 {op}，实际 {self.peek()}")

    def ident(self, allow_keyword: bool = False) -> str:
        t = self.peek()
        if t is None or t[0] != "ident":
            raise SqlError(f"期望标识符，实际 {t}")
        if not allow_keyword and t[1].upper() in NEVER_COLUMN:
            raise SqlError(f"期望标识符，实际关键字 {t[1]}")
        self.i += 1
        return t[1]

    def literal(self) -> Any:
        t = self.peek()
        if t is None:
            raise SqlError("期望字面量")
        kind, text = t
        if kind == "str":
            self.i += 1
            return text[1:-1].replace("''", "'")
        if kind == "num":
            self.i += 1
            return float(text) if "." in text else int(text)
        if kind == "ident" and text.upper() == "NULL":
            self.i += 1
            return None
        raise SqlError(f"期望字面量，实际 {t}")

    def col(self) -> Col:
        first = self.ident()
        if self.eat_op("."):
            return Col(self.ident(allow_keyword=True), first)
        return Col(first)

    def operand(self) -> Any:
        t = self.peek()
        if t is not None and t[0] == "ident" and t[1].upper() != "NULL":
            return self.col()
        return Lit(self.literal())


# ====================================================================== 语法
def parse(sql: str):
    p = _P(sql)
    t = p.peek()
    if t is None:
        raise SqlError("空语句")
    kw = t[1].upper() if t[0] == "ident" else ""
    if kw == "CREATE":
        stmt = _create(p)
    elif kw == "INSERT":
        stmt = _insert(p)
    elif kw == "UPDATE":
        stmt = _update(p)
    elif kw == "DELETE":
        stmt = _delete(p)
    elif kw == "EXPLAIN":
        p.i += 1
        stmt = _select(p)
        stmt.explain = True
    elif kw == "SELECT":
        stmt = _select(p)
    else:
        raise SqlError(f"不支持的语句：{t[1]}")
    if not p.at_end():
        raise SqlError(f"语句尾部有多余记号：{p.peek()}")
    return stmt


def _create(p: _P) -> CreateTable:
    p.need_kw("CREATE")
    p.need_kw("TABLE")
    name = p.ident()
    p.need_op("(")
    cols: list[str] = []
    types: dict[str, str] = {}
    pk: str | None = None
    while True:
        if p.eat_kw("PRIMARY"):
            p.need_kw("KEY")
            p.need_op("(")
            pk = p.ident()
            p.need_op(")")
        else:
            c = p.ident()
            tname = p.ident(allow_keyword=True).upper()
            types[c] = {"INT": "int", "FLOAT": "float"}.get(
                tname, "str") if tname in ("INT", "FLOAT", "STR", "STRING", "TEXT",
                                           "VARCHAR", "DATE", "BOOL") else "str"
            if p.eat_kw("PRIMARY"):
                p.need_kw("KEY")
                pk = c
            cols.append(c)
        if not p.eat_op(","):
            break
    p.need_op(")")
    shard_key = pk or cols[0]
    strategy = "hash"
    num_shards = None
    if p.eat_kw("SHARD"):
        p.need_kw("BY")
        shard_key = p.col().name
    if p.eat_kw("USING"):
        strategy = p.ident(allow_keyword=True).lower()
        if strategy not in ("hash", "range"):
            raise SqlError(f"未知分片策略 {strategy}")
        if p.peek() is not None and p.peek()[0] == "num":
            num_shards = int(p.literal())
    return CreateTable(name, cols, types, pk or cols[0], shard_key, strategy, num_shards)


def _insert(p: _P) -> Insert:
    p.need_kw("INSERT")
    p.need_kw("INTO")
    table = p.ident()
    p.need_op("(")
    cols = [p.ident(allow_keyword=True)]
    while p.eat_op(","):
        cols.append(p.ident(allow_keyword=True))
    p.need_op(")")
    p.need_kw("VALUES")
    rows: list[list[Any]] = []
    while True:
        p.need_op("(")
        vals = [p.literal()]
        while p.eat_op(","):
            vals.append(p.literal())
        p.need_op(")")
        rows.append(vals)
        if not p.eat_op(","):
            break
    return Insert(table, cols, rows)


def _where(p: _P) -> list[Cond]:
    conds: list[Cond] = []
    if not p.eat_kw("WHERE"):
        return conds
    while True:
        left = p.operand()
        t = p.peek()
        if p.eat_kw("IN"):
            p.need_op("(")
            vals = [p.literal()]
            while p.eat_op(","):
                vals.append(p.literal())
            p.need_op(")")
            conds.append(Cond(left, "IN", vals, "in"))
        elif p.eat_kw("IS"):
            neg = p.eat_kw("NOT")
            p.need_kw("NULL")
            conds.append(Cond(left, "IS NOT" if neg else "IS", None, "is_null"))
        elif t is not None and t[0] == "op" and t[1] in CMP_OPS:
            p.i += 1
            conds.append(Cond(left, t[1], p.operand()))
        else:
            raise SqlError(f"期望比较运算符，实际 {t}")
        if not p.eat_kw("AND"):
            break
    return conds


def _update(p: _P) -> Update:
    p.need_kw("UPDATE")
    table = p.ident()
    p.need_kw("SET")
    sets: list[tuple[str, Any]] = []
    while True:
        col = p.ident(allow_keyword=True)
        p.need_op("=")
        t = p.peek()
        if t is not None and t[0] == "ident" and p.peek(1) is not None and \
                p.peek(1)[0] == "op" and p.peek(1)[1] in ("+", "-") and \
                t[1].upper() != "NULL":
            src = p.col()
            op = p.peek()[1]
            p.i += 1
            sets.append((col, Arith(src, op, p.literal())))
        else:
            sets.append((col, Lit(p.literal())))
        if not p.eat_op(","):
            break
    return Update(table, sets, _where(p))


def _delete(p: _P) -> Delete:
    p.need_kw("DELETE")
    p.need_kw("FROM")
    table = p.ident()
    return Delete(table, _where(p))


def _select(p: _P) -> Select:
    p.need_kw("SELECT")
    items: list[SelectItem] = []
    if p.eat_op("*"):
        items.append(SelectItem(Col("*")))
    else:
        while True:
            items.append(_select_item(p))
            if not p.eat_op(","):
                break
    p.need_kw("FROM")
    table = p.ident()
    # 可选的表别名：紧跟一个非关键字标识符；否则视为新子句开始（如 EXPLAIN 只需
    # 解析到 FROM 表名，别名后若出现 JOIN/WHERE 等由后续逻辑处理）
    alias = None
    nxt = p.peek()
    if nxt is not None and nxt[0] == "ident" and nxt[1].upper() not in NEVER_COLUMN:
        alias = p.ident()
    join = None
    if p.eat_kw("JOIN"):
        jt = p.ident()
        jalias = None
        if p.peek() is not None and p.peek()[0] == "ident" and \
                p.peek()[1].upper() not in NEVER_COLUMN:
            jalias = p.ident(allow_keyword=True)
        p.need_kw("ON")
        a = p.operand()
        p.need_op("=")
        b = p.operand()
        join = Join(jt, a, b, jalias)
    conds = _where(p)
    gb: list[Col] = []
    if p.eat_kw("GROUP"):
        p.need_kw("BY")
        gb.append(p.col())
        while p.eat_op(","):
            gb.append(p.col())
    ob: list[tuple[Any, str]] = []
    if p.eat_kw("ORDER"):
        p.need_kw("BY")
        while True:
            term = _term(p)
            direction = "DESC" if p.eat_kw("DESC") else ("ASC" if p.eat_kw("ASC") else "ASC")
            ob.append((term, direction))
            if not p.eat_op(","):
                break
    limit = None
    if p.eat_kw("LIMIT"):
        limit = int(p.literal())
    return Select(items, table, alias, conds, join, gb, ob, limit)


def _term(p: _P) -> Any:
    t = p.peek()
    if t is not None and t[0] == "ident" and t[1].upper() in AGG_FUNCS and \
            p.peek(1) is not None and p.peek(1)[1] == "(":
        p.i += 2
        if p.eat_op("*"):
            p.need_op(")")
            return Agg(t[1].upper(), None)
        arg = p.col()
        p.need_op(")")
        return Agg(t[1].upper(), arg)
    if t is not None and t[0] == "op" and t[1] == "(":
        p.i += 1
        inner = _term(p)
        p.need_op(")")
        return inner
    if t is not None and t[0] == "ident" and t[1].upper() != "NULL":
        return p.col()
    return Lit(p.literal())


def _select_item(p: _P) -> SelectItem:
    expr = _term(p)
    alias = None
    if p.eat_kw("AS"):
        alias = p.ident(allow_keyword=True)
    elif p.peek() is not None and p.peek()[0] == "ident" and \
            p.peek()[1].upper() not in NEVER_COLUMN:
        alias = p.ident()
    return SelectItem(expr, alias)