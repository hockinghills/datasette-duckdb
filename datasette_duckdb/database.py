"""A Datasette Database backed by DuckDB, mixing Parquet files and attached SQLite databases.

Datasette asks its Database object for tables, columns, keys and so on. Instead of faking SQLite's
catalog queries, this class answers from DuckDB's own catalog plus the plugin config, so nothing
depends on the exact SQL strings Datasette happens to use internally.
"""
from __future__ import annotations

import glob as globlib
import json
import os
import sqlite3
import threading
from collections import OrderedDict, defaultdict
from pathlib import Path

import duckdb
from datasette.database import Database
from datasette.utils import Column

from .connection import Connection


def _q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _lit(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


# SQLite's json_each / json_type semantics on top of DuckDB's (DuckDB returns JSON-encoded values and
# its own type names: VARCHAR, UBIGINT, ...). Used by translate.py for json_each(...) and json_type(...).
_SQLITE_JSON_MACROS = """
CREATE OR REPLACE MACRO sqlite_json_type_name(t, v) AS CASE t
    WHEN 'VARCHAR' THEN 'text' WHEN 'DOUBLE' THEN 'real' WHEN 'NULL' THEN 'null'
    WHEN 'ARRAY' THEN 'array' WHEN 'OBJECT' THEN 'object'
    WHEN 'BOOLEAN' THEN CASE WHEN CAST(v AS VARCHAR) = 'true' THEN 'true' ELSE 'false' END
    ELSE 'integer' END;
CREATE OR REPLACE MACRO sqlite_json_type(j) AS sqlite_json_type_name(json_type(CAST(j AS JSON)), CAST(j AS JSON));
-- value/atom are text: DuckDB columns have one type, while SQLite's json_each mixes integer, real
-- and text per row. Booleans follow SQLite (1/0). Compare numerically with CAST(value AS ...).
CREATE OR REPLACE MACRO sqlite_json_scalar(t, v) AS CASE
    WHEN t = 'BOOLEAN' THEN CASE WHEN CAST(v AS VARCHAR) = 'true' THEN '1' ELSE '0' END
    WHEN t IN ('ARRAY', 'OBJECT') THEN CAST(v AS VARCHAR)
    ELSE v ->> '$' END;
CREATE OR REPLACE MACRO sqlite_json_each(j) AS TABLE
    SELECT key, sqlite_json_scalar(type, value) AS value, sqlite_json_type_name(type, value) AS type,
           CASE WHEN type IN ('ARRAY', 'OBJECT') THEN NULL ELSE sqlite_json_scalar(type, value) END AS atom,
           id, parent, fullkey, path
    FROM json_each(CAST(j AS JSON));
"""


# Table functions user SQL may call. Everything that reads files or exposes server state
# (read_csv, read_text, sqlite_scan, duckdb_settings, ...) is absent on purpose.
ALLOWED_TABLE_FUNCTIONS = frozenset({"sqlite_json_each", "json_each", "json_tree", "range", "generate_series", "unnest"})
# Scalar functions that reveal server configuration (current_setting would list file paths).
DENIED_FUNCTIONS = frozenset({"current_setting", "getenv"})


def _walk_refs(node, refs, ctes, functions):
    if isinstance(node, dict):
        if node.get("type") in ("BASE_TABLE", "TABLE_FUNCTION"):
            refs.append(node)
        if node.get("class") == "FUNCTION" and node.get("function_name"):
            functions.add(node["function_name"].lower())
        cte_map = node.get("cte_map")
        if isinstance(cte_map, dict):
            ctes.update(m.get("key", "").lower() for m in cte_map.get("map", []))
        for v in node.values():
            _walk_refs(v, refs, ctes, functions)
    elif isinstance(node, list):
        for v in node:
            _walk_refs(v, refs, ctes, functions)


def _setting_value(v) -> str:
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (int, float)):
        return str(v)
    return _lit(str(v))


def _as_list(pk):
    if not pk:
        return []
    return [pk] if isinstance(pk, str) else list(pk)


class DuckDBDatabase(Database):
    # is_mutable stays True: in Datasette 0.65 it does not drive any write UI. False would advertise a
    # "download database" link for a file that doesn't exist and count every table at startup with a
    # one-hour limit. Writes are refused in connect(write=True) and execute_write_fn().
    def __init__(self, ds, name: str, config: dict):
        super().__init__(ds, is_mutable=True)
        self.engine = "duckdb"
        self._config = config
        self._tables: dict[str, dict] = {}  # name -> {kind, pk, columns}
        self._fks: dict[str, list[dict]] = defaultdict(list)  # table -> outgoing fks
        self._files: list[str] = []
        self._sqlite_files: list[str] = []
        self._checked: OrderedDict[str, str | None] = OrderedDict()
        self._checked_lock = threading.Lock()
        self._base = duckdb.connect(config.get("file", ":memory:"), read_only=bool(config.get("file")))
        for k, v in (config.get("settings") or {}).items():
            self._base.execute(f"SET {k} = {_setting_value(v)}")
        self._base.execute(_SQLITE_JSON_MACROS)
        self._build()
        self.identifiers = frozenset(
            [n.lower() for n in self._tables] + [c[0].lower() for i in self._tables.values() for c in i["columns"]]
        )
        self._lock_down()

    # ---------- setup ----------
    def _build(self):
        cfg = self._config
        exclude = set(cfg.get("exclude", []))
        pks = cfg.get("primary_keys", {})

        if cfg.get("attach"):
            self._base.execute("INSTALL sqlite; LOAD sqlite;")
        for alias, path in (cfg.get("attach") or {}).items():
            self._attach_sqlite(alias, path, exclude, pks)

        for table, pattern in (cfg.get("parquet") or {}).items():
            pattern = os.path.expanduser(pattern)
            files = sorted(globlib.glob(pattern, recursive=True))
            if not files:
                raise ValueError(f"datasette-duckdb: no Parquet files match {pattern!r} for table {table!r}")
            files = [os.path.abspath(f) for f in files]
            self._files += files
            # Only trust a key the config declares: verifying uniqueness of a column across a large
            # dataset at startup is too expensive, and a non-unique key breaks keyset pagination.
            # Without one, (file, row-in-file) is stable and unique.
            pk = _as_list(pks.get(table)) or ["filename", "file_row_number"]
            row_ids = pk == ["filename", "file_row_number"]
            self._base.execute(f"CREATE OR REPLACE VIEW {_q(table)} AS SELECT * FROM {self._parquet_source(files, row_ids)}")
            self._tables[table] = {"kind": "parquet", "pk": pk}

        for table, fks in (cfg.get("foreign_keys") or {}).items():
            if not isinstance(fks, dict):
                raise ValueError(f"datasette-duckdb: foreign_keys.{table} must map column -> 'table.column'")
            for column, target in fks.items():
                if not isinstance(target, str) or target.count(".") != 1 or "" in target.split("."):
                    raise ValueError(
                        f"datasette-duckdb: foreign_keys.{table}.{column} is {target!r}; expected 'table.column'"
                    )
                other_table, other_column = target.split(".")
                self._fks[table] = [f for f in self._fks[table] if f["column"] != column]
                self._fks[table].append({"column": column, "other_table": other_table, "other_column": other_column,
                                         "on_update": "NO ACTION", "on_delete": "NO ACTION", "match": "NONE"})

        for name, info in self._tables.items():
            info["columns"] = self._base.execute(f"DESCRIBE {_q(name)}").fetchall()

        # DuckDB's built-in sqlite_master compatibility view also lists attached catalogs' internals.
        # Shadow it in `main` with exactly what this database exposes, for any code that still asks.
        self._base.execute("CREATE OR REPLACE TABLE main.sqlite_master (type VARCHAR, name VARCHAR, tbl_name VARCHAR, rootpage INTEGER, sql VARCHAR)")
        self._base.executemany(
            "INSERT INTO main.sqlite_master SELECT ?, view_name, view_name, 0, sql FROM duckdb_views() WHERE view_name = ? AND schema_name = 'main'",
            [("view" if i["kind"] == "view" else "table", n) for n, i in self._tables.items()],
        )

    @staticmethod
    def _parquet_source(files: list[str], row_ids: bool) -> str:
        # The glob is expanded here, at startup, into an explicit file list: the lockdown below can
        # then allow exactly these files rather than whole directories (DuckDB needs directory access
        # to expand a glob itself). Hive partition columns still come from the paths.
        opts = ["hive_partitioning = true", "union_by_name = true"]
        if row_ids:
            opts += ["filename = true", "file_row_number = true"]
        return f"read_parquet([{', '.join(_lit(f) for f in files)}], {', '.join(opts)})"

    def _lock_down(self):
        """Users can run their own SQL. Without this, DuckDB's file functions (read_csv, read_text,
        read_parquet, COPY, ATTACH) would read or write any path the server can reach. Allow only the
        configured files (exactly those files: no directories), stop extension installs/loads, and lock
        the configuration so SQL can't undo it."""
        paths = sorted(set(self._files))
        self._base.execute("SET allowed_directories = []")
        self._base.execute(f"SET allowed_paths = [{', '.join(_lit(x) for x in paths)}]")
        self._base.execute("SET enable_external_access = false")
        self._base.execute("SET autoinstall_known_extensions = false")
        self._base.execute("SET autoload_known_extensions = false")
        self._base.execute("SET lock_configuration = true")

    def _attach_sqlite(self, alias, path, exclude, pks):
        path = os.path.abspath(os.path.expanduser(path))
        self._files.append(path)
        self._sqlite_files.append(path)
        self._base.execute(f"ATTACH {_lit(path)} AS {_q(alias)} (TYPE sqlite, READ_ONLY)")
        # as_uri() percent-encodes characters like '?' and '#' that would otherwise end the path
        lite = sqlite3.connect(Path(path).as_uri() + "?mode=ro", uri=True)
        rows = lite.execute("SELECT name, type, sql FROM sqlite_master WHERE type IN ('table','view')").fetchall()
        # FTS virtual tables and their shadow tables are SQLite-internal; DuckDB can't query them.
        skip = {n for n, _t, sql in rows if sql and "VIRTUAL TABLE" in sql.upper()}
        try:
            skip |= {r[1] for r in lite.execute("PRAGMA table_list") if r[2] in ("shadow", "virtual")}
        except sqlite3.Error:  # SQLite < 3.37: fall back to the known FTS3/4/5 shadow suffixes
            suffixes = ("_data", "_idx", "_content", "_docsize", "_config", "_segments", "_segdir", "_stat")
            skip |= {v + s for v in list(skip) for s in suffixes}
        for name, type_, _sql in rows:
            if name.startswith("sqlite_") or name in exclude or name in skip:
                continue
            if name in self._tables:
                continue  # an earlier source wins
            if type_ == "view":
                self._base.execute(f"CREATE OR REPLACE VIEW {_q(name)} AS SELECT * FROM {_q(alias)}.{_q(name)}")
                self._tables[name] = {"kind": "view", "pk": []}
                continue
            declared = [r[1] for r in sorted(lite.execute(f"PRAGMA table_info({_q(name)})"), key=lambda r: r[5]) if r[5]]
            pk = _as_list(pks.get(name)) or declared
            if pk:
                self._base.execute(f"CREATE OR REPLACE VIEW {_q(name)} AS SELECT * FROM {_q(alias)}.{_q(name)}")
            else:
                self._base.execute(f"CREATE OR REPLACE VIEW {_q(name)} AS SELECT rowid, * FROM {_q(alias)}.{_q(name)}")
            self._tables[name] = {"kind": "sqlite", "pk": pk}
            # PRAGMA foreign_key_list: id, seq, table, from, to, on_update, on_delete, match.
            # Rows sharing an id form one composite constraint, which Datasette can't represent: skip those.
            constraints = defaultdict(list)
            for row in lite.execute(f"PRAGMA foreign_key_list({_q(name)})"):
                constraints[row[0]].append(row)
            for parts in constraints.values():
                if len(parts) != 1:
                    continue
                _id, _seq, other, frm, to, on_update, on_delete, match = parts[0]
                self._fks[name].append({"column": frm, "other_table": other, "other_column": to,
                                        "on_update": on_update, "on_delete": on_delete, "match": match})
        lite.close()

    # ---------- what user SQL may do ----------
    def check_query(self, raw, sql: str) -> None:
        """Raise sqlite3.OperationalError unless `sql` is exactly one SELECT reading only this
        database's exposed tables. Uses DuckDB's own parser, the one that will execute the query, so
        nothing the translator does (or misses) can widen access. Enforces: no extra statements
        (`select 1; drop view t`, `...; copy ... to`), no other catalogs (excluded or attached tables
        reached as alias.main.t), no file scans ('x.parquet', read_csv, sqlite_scan), no settings."""
        with self._checked_lock:
            if sql in self._checked:
                self._checked.move_to_end(sql)
                problem = self._checked[sql]
                if problem:
                    raise sqlite3.OperationalError(problem)
                return
        problem = self._find_problem(raw, sql)
        with self._checked_lock:
            self._checked[sql] = problem
            if len(self._checked) > 4096:
                self._checked.popitem(last=False)
        if problem:
            raise sqlite3.OperationalError(problem)

    def _find_problem(self, raw, sql: str):
        try:
            statements = duckdb.extract_statements(sql)
        except duckdb.Error as e:
            return str(e)
        if len(statements) != 1:
            return "Only a single SQL statement is allowed"
        if statements[0].type != duckdb.StatementType.SELECT:
            return "Only SELECT queries are allowed (this database is read-only)"
        tree = json.loads(raw.execute("SELECT json_serialize_sql(?)", [sql]).fetchone()[0])
        if tree.get("error"):
            return tree.get("error_message") or "Could not parse query"
        refs, ctes, functions = [], set(), set()
        _walk_refs(tree, refs, ctes, functions)
        allowed = {n.lower() for n in self._tables} | {"sqlite_master"} | ctes
        for ref in refs:
            if ref["type"] == "TABLE_FUNCTION":
                fn = (ref.get("function") or {}).get("function_name", "").lower()
                if fn not in ALLOWED_TABLE_FUNCTIONS:
                    return f"Table function {fn}() is not available"
                continue
            catalog, schema, name = ref.get("catalog_name") or "", ref.get("schema_name") or "", ref.get("table_name") or ""
            if catalog.lower() not in ("", "memory") or schema.lower() not in ("", "main") or name.lower() not in allowed:
                full = ".".join(x for x in (catalog, schema, name) if x)
                return f"Table {full} is not available"
        denied = functions & DENIED_FUNCTIONS
        if denied:
            return f"Function {sorted(denied)[0]}() is not available"
        return None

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
            return cols, [[i, 0, f["other_table"], f["column"], f["other_column"], f["on_update"], f["on_delete"], f["match"]]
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
        # Attached SQLite files are an implementation detail: their tables are exposed as views in
        # this database. Datasette would otherwise query them as SQLite attachments (PRAGMA x.table_info).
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
