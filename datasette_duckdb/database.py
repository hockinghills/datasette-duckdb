"""A Datasette Database backed by DuckDB, mixing Parquet files and attached SQLite databases.

Datasette asks its Database object for tables, columns, keys and so on. Instead of faking SQLite's
catalog queries, this class answers from DuckDB's own catalog plus the plugin config, so nothing
depends on the exact SQL strings Datasette happens to use internally.
"""
from __future__ import annotations

import glob as globlib
import os
import sqlite3
from collections import defaultdict

import duckdb
from datasette.database import Database
from datasette.utils import Column

from .connection import Connection


def _q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _lit(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


class DuckDBDatabase(Database):
    def __init__(self, ds, name: str, config: dict):
        super().__init__(ds, is_mutable=True)
        self.engine = "duckdb"
        self._config = config
        self._tables: dict[str, dict] = {}  # name -> {kind, pk, columns}
        self._fks: dict[str, list[dict]] = defaultdict(list)  # table -> outgoing fks
        self._files: list[str] = []
        self._base = duckdb.connect(config.get("file", ":memory:"), read_only=bool(config.get("file")))
        for k, v in (config.get("settings") or {}).items():
            self._base.execute(f"SET {k} = {_lit(str(v))}")
        self._build()

    # ---------- setup ----------
    def _build(self):
        cfg = self._config
        exclude = set(cfg.get("exclude", []))
        pks = cfg.get("primary_keys", {})

        for alias, path in (cfg.get("attach") or {}).items():
            self._attach_sqlite(alias, path, exclude, pks)

        for table, pattern in (cfg.get("parquet") or {}).items():
            pattern = os.path.expanduser(pattern)
            files = sorted(globlib.glob(pattern, recursive=True))
            if not files:
                raise ValueError(f"datasette-duckdb: no Parquet files match {pattern!r} for table {table!r}")
            self._files += files
            src = f"read_parquet({_lit(pattern)}, hive_partitioning = true, union_by_name = true"
            pk = pks.get(table)
            if isinstance(pk, str):
                pk = [pk]
            if not pk:
                cols = [r[0] for r in self._base.execute(f"DESCRIBE SELECT * FROM {src})").fetchall()]
                if "id" in cols:
                    pk = ["id"]
                else:
                    # no key column: (file, row-in-file) is stable and unique
                    src += ", filename = true, file_row_number = true"
                    pk = ["filename", "file_row_number"]
            self._base.execute(f"CREATE OR REPLACE VIEW {_q(table)} AS SELECT * FROM {src})")
            self._tables[table] = {"kind": "parquet", "pk": pk}

        for table, fks in (cfg.get("foreign_keys") or {}).items():
            for column, target in fks.items():
                other_table, other_column = target.split(".", 1)
                self._fks[table] = [f for f in self._fks[table] if f["column"] != column]
                self._fks[table].append({"column": column, "other_table": other_table, "other_column": other_column})

        for name, info in self._tables.items():
            info["columns"] = self._base.execute(f"DESCRIBE {_q(name)}").fetchall()

        # DuckDB's built-in sqlite_master compatibility view also lists attached catalogs' internals.
        # Shadow it in `main` with exactly what this database exposes, for any code that still asks.
        self._base.execute("CREATE OR REPLACE TABLE main.sqlite_master (type VARCHAR, name VARCHAR, tbl_name VARCHAR, rootpage INTEGER, sql VARCHAR)")
        self._base.executemany(
            "INSERT INTO main.sqlite_master SELECT ?, view_name, view_name, 0, sql FROM duckdb_views() WHERE view_name = ? AND schema_name = 'main'",
            [("view" if i["kind"] == "view" else "table", n) for n, i in self._tables.items()],
        )

    def _attach_sqlite(self, alias, path, exclude, pks):
        path = os.path.expanduser(path)
        self._files.append(path)
        self._base.execute("INSTALL sqlite; LOAD sqlite;")
        self._base.execute(f"ATTACH {_lit(path)} AS {_q(alias)} (TYPE sqlite, READ_ONLY)")
        lite = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        rows = lite.execute("SELECT name, type, sql FROM sqlite_master WHERE type IN ('table','view')").fetchall()
        fts = [n for n, _t, sql in rows if sql and "VIRTUAL TABLE" in sql.upper()]
        for name, type_, _sql in rows:
            if name.startswith("sqlite_") or name in exclude or any(name.startswith(f) for f in fts):
                continue
            if name in self._tables:
                continue  # an earlier source wins
            if type_ == "view":
                self._base.execute(f"CREATE OR REPLACE VIEW {_q(name)} AS SELECT * FROM {_q(alias)}.{_q(name)}")
                self._tables[name] = {"kind": "view", "pk": []}
                continue
            declared = [r[1] for r in sorted(lite.execute(f"PRAGMA table_info({_q(name)})"), key=lambda r: r[5]) if r[5]]
            pk = pks.get(name) or declared
            if isinstance(pk, str):
                pk = [pk]
            if pk:
                self._base.execute(f"CREATE OR REPLACE VIEW {_q(name)} AS SELECT * FROM {_q(alias)}.{_q(name)}")
            else:
                self._base.execute(f"CREATE OR REPLACE VIEW {_q(name)} AS SELECT rowid, * FROM {_q(alias)}.{_q(name)}")
            self._tables[name] = {"kind": "sqlite", "pk": pk}
            for _id, _seq, other, frm, to, *_ in lite.execute(f"PRAGMA foreign_key_list({_q(name)})"):
                self._fks[name].append({"column": frm, "other_table": other, "other_column": to})
        lite.close()

    # ---------- connections ----------
    def connect(self, write=False):
        if write:
            raise sqlite3.OperationalError("datasette-duckdb databases are read-only")
        return Connection(self._base.cursor(), catalog=self)

    async def execute_write_fn(self, fn, block=True):
        raise sqlite3.OperationalError("datasette-duckdb databases are read-only")

    @property
    def size(self):
        return sum(os.path.getsize(f) for f in self._files if os.path.exists(f))

    @property
    def mtime_ns(self):
        return None

    @property
    def hash(self):
        return None

    # ---------- SQLite PRAGMAs that Datasette sends to connections ----------
    def pragma(self, name, arg):
        """Return (columns, rows) for a SQLite PRAGMA, or None to let DuckDB handle it."""
        if name in ("table_info", "table_xinfo"):
            cols = ["cid", "name", "type", "notnull", "dflt_value", "pk"] + (["hidden"] if name == "table_xinfo" else [])
            if arg not in self._tables:
                return cols, []
            pk = self._tables[arg]["pk"]
            rows = []
            for i, c in enumerate(self._visible_columns(arg)):
                row = [i, c[0], c[1], int(c[2] == "NO"), None, (pk.index(c[0]) + 1) if c[0] in pk else 0]
                rows.append(row + [0] if name == "table_xinfo" else row)
            return cols, rows
        if name == "foreign_key_list":
            cols = ["id", "seq", "table", "from", "to", "on_update", "on_delete", "match"]
            return cols, [[i, 0, f["other_table"], f["column"], f["other_column"], "NO ACTION", "NO ACTION", "NONE"]
                          for i, f in enumerate(self._fks.get(arg, []))]
        if name in ("index_list", "index_info", "index_xinfo"):
            return ["seq", "name", "unique", "origin", "partial"], []
        if name == "schema_version":
            return ["schema_version"], [[1]]
        if name == "database_list":
            return ["seq", "name", "file"], [[0, "main", ""]]
        if name in ("query_only", "cache_size", "recursive_triggers", "foreign_keys", "journal_mode", "synchronous"):
            return [name], [[0]]
        if name in ("compile_options", "function_list", "functions", "module_list"):
            return ["name"], []
        return None

    # ---------- introspection, answered directly ----------
    def _names(self, *kinds):
        return [n for n, i in self._tables.items() if i["kind"] in kinds]

    async def table_names(self):
        return self._names("parquet", "sqlite")

    async def view_names(self):
        return self._names("view")

    async def table_exists(self, table):
        return table in self._tables and self._tables[table]["kind"] != "view"

    async def attached_databases(self):
        return []

    def _visible_columns(self, table):
        info = self._tables[table]
        cols = info["columns"]
        if info["kind"] == "sqlite" and not info["pk"]:
            cols = [c for c in cols if c[0] != "rowid"]
        return cols

    async def table_columns(self, table):
        return [c[0] for c in self._visible_columns(table)] if table in self._tables else []

    async def table_column_details(self, table):
        if table not in self._tables:
            return []
        pk = self._tables[table]["pk"]
        return [
            Column(cid=i, name=c[0], type=c[1], notnull=int(c[2] == "NO"), default_value=None,
                   is_pk=(pk.index(c[0]) + 1) if c[0] in pk else 0, hidden=0)
            for i, c in enumerate(self._visible_columns(table))
        ]

    async def primary_keys(self, table):
        return list(self._tables.get(table, {}).get("pk", []))

    async def fts_table(self, table):
        return None

    async def foreign_keys_for_table(self, table):
        return list(self._fks.get(table, []))

    async def get_all_foreign_keys(self):
        out = {t: {"incoming": [], "outgoing": []} for t in self._tables}
        for table, fks in self._fks.items():
            if table not in out:
                continue
            for fk in fks:
                if fk["other_table"] not in out:
                    continue
                out[table]["outgoing"].append({"other_table": fk["other_table"], "column": fk["column"], "other_column": fk["other_column"]})
                out[fk["other_table"]]["incoming"].append({"other_table": table, "column": fk["other_column"], "other_column": fk["column"]})
        return out

    async def hidden_table_names(self):
        meta = self.ds.metadata(database=self.name) or {}
        hidden = [t for t, m in (meta.get("tables") or {}).items() if m.get("hidden")]
        return [t for t in self._tables if t in hidden]

    async def get_table_definition(self, table, type_="table"):
        row = self._base.execute(
            "SELECT sql FROM duckdb_views() WHERE view_name = ? AND schema_name = 'main'", [table]
        ).fetchone()
        return row[0] if row else None

    async def get_view_definition(self, view):
        # Everything is a DuckDB view internally; only report real views as views to Datasette
        # (it switches tables to slow offset pagination and drops row pages for views).
        if self._tables.get(view, {}).get("kind") != "view":
            return None
        return await self.get_table_definition(view, "view")
