"""元数据目录（catalog）：表定义与"分片号 -> 复制组"的归属表。

目录本身也是**复制**的：它存放在 catalog 复制组（c1）的 Raft 日志里，
因此表定义与分片布局在 c1 组内线性一致。任何查询都先读目录再取数据，
目录不可读时查询直接返回 Unavailable——这是本系统选 CP 的一个具体落点。

catalog 组里的元数据键：
    catalog:tables                   -> ["orders", "users"]
    catalog:table:<name>             -> TableSchema.describe() 的 JSON
    catalog:placement:<name>:<shard> -> ["g1"]（分片所在复制组）
"""

from __future__ import annotations

import json

from .shard import TableSchema

LIST_KEY = "catalog:tables"


class CatalogError(RuntimeError):
    pass


def table_key(table: str) -> str:
    return f"catalog:table:{table}"


def placement_key(table: str, shard: int) -> str:
    return f"catalog:placement:{table}:{shard}"


class Catalog:
    """目录读写；kv 访问由 Cluster 注入（读走 ReadIndex、写走 Raft 提案）。"""

    def __init__(self, kv_read, kv_write):
        self._read = kv_read        # fn(keys) -> (ok, {key: value | None})
        self._write = kv_write      # fn(items: dict[str, str | None]) -> (ok, err)
        self._schemas: dict[str, TableSchema] = {}
        self._placement: dict[tuple[str, int], str] = {}
        self._loaded = False

    # ------------------------------------------------------------ 读
    def refresh(self) -> None:
        ok, vals = self._read([LIST_KEY])
        if not ok:
            raise CatalogError("catalog unavailable")
        names = json.loads(vals[LIST_KEY]) if vals.get(LIST_KEY) else []
        if not names:
            self._schemas.clear()
            self._placement.clear()
            self._loaded = True
            return
        keys = [table_key(n) for n in names]
        ok, descs = self._read(keys)
        if not ok:
            raise CatalogError("catalog unavailable")
        schemas: dict[str, TableSchema] = {}
        for n in names:
            raw = descs.get(table_key(n))
            if raw is None:
                raise CatalogError(f"catalog entry missing for {n}")
            schemas[n] = TableSchema.from_desc(json.loads(raw))
        pkeys = [placement_key(n, s) for n, sc in schemas.items()
                 for s in range(sc.strategy.num_shards)]
        ok, pl = self._read(pkeys) if pkeys else (True, {})
        if not ok:
            raise CatalogError("catalog unavailable")
        placement: dict[tuple[str, int], str] = {}
        for n, sc in schemas.items():
            for s in range(sc.strategy.num_shards):
                raw = pl.get(placement_key(n, s))
                if raw is None:
                    raise CatalogError(f"placement missing for {n}#{s}")
                placement[(n, s)] = json.loads(raw)[0]
        self._schemas, self._placement = schemas, placement
        self._loaded = True

    def ensure(self) -> None:
        if not self._loaded:
            self.refresh()

    # ------------------------------------------------------------ 查询
    def schema(self, table: str) -> TableSchema:
        self.ensure()
        if table not in self._schemas:
            raise KeyError(f"表 {table} 不存在")
        return self._schemas[table]

    def table_names(self) -> list[str]:
        self.ensure()
        return list(self._schemas)

    def group_for(self, table: str, shard: int) -> str:
        self.ensure()
        key = (table, shard)
        if key not in self._placement:
            raise KeyError(f"分片 {table}#{shard} 不存在")
        return self._placement[key]

    def layout(self, table: str) -> list[str]:
        """分片号 -> 复制组，按分片顺序。"""
        sc = self.schema(table)
        return [self.group_for(table, s) for s in range(sc.strategy.num_shards)]

    # ------------------------------------------------------------ 写
    def create_table(self, schema: TableSchema) -> None:
        names = self.table_names() if self._loaded else []
        if schema.name in names:
            raise CatalogError(f"表 {schema.name} 已存在")
        items: dict[str, str | None] = {
            table_key(schema.name): json.dumps(schema.describe(), ensure_ascii=False),
            LIST_KEY: json.dumps(sorted(names + [schema.name])),
        }
        for s in range(schema.strategy.num_shards):
            items[placement_key(schema.name, s)] = json.dumps([f"g{s + 1}"])
        ok, err = self._write(items)
        if not ok:
            raise CatalogError(f"catalog 写入失败：{err}")
        self.refresh()

    def set_layout(self, table: str, groups: list[str]) -> None:
        """迁移后只更新归属（分片数不变）。"""
        items = {placement_key(table, s): json.dumps([g]) for s, g in enumerate(groups)}
        ok, err = self._write(items)
        if not ok:
            raise CatalogError(f"catalog 写入失败：{err}")
        self.refresh()

    def set_layout_and_strategy(self, table: str, groups: list[str],
                                desc: dict) -> None:
        """再分片：分片数与分片函数一起替换（同一批内一次性生效）。"""
        items: dict[str, str | None] = {
            table_key(table): json.dumps(desc, ensure_ascii=False)}
        old = self._schemas.get(table)
        if old is not None:
            for s in range(len(groups), old.strategy.num_shards):
                items[placement_key(table, s)] = None
        for s, g in enumerate(groups):
            items[placement_key(table, s)] = json.dumps([g])
        ok, err = self._write(items)
        if not ok:
            raise CatalogError(f"catalog 写入失败：{err}")
        self.refresh()

    def drop_table(self, table: str) -> None:
        sc = self.schema(table)
        items: dict[str, str | None] = {table_key(table): None,
                                        LIST_KEY: json.dumps(
                                            [n for n in self.table_names() if n != table])}
        for s in range(sc.strategy.num_shards):
            items[placement_key(table, s)] = None
        ok, err = self._write(items)
        if not ok:
            raise CatalogError(f"catalog 写入失败：{err}")
        self.refresh()