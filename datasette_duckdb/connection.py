"""A DuckDB connection that behaves like the sqlite3 connection Datasette expects.

* SQL goes through translate.to_duckdb (SQLite dialect -> DuckDB)
* DuckDB errors are re-raised as sqlite3 errors, so Datasette's own error handling applies
  (bad SQL shows a normal error page; failing facet suggestions are skipped quietly)
* Datasette's time limit (sqlite3 progress handler) is implemented with DuckDB's interrupt()
* Rows support row[0], row["col"] and row.keys(), like sqlite3.Row
* Values Datasette can't render (dates, decimals, lists, structs) are converted on the way out
"""
from __future__ import annotations

import base64
import datetime as dt
import decimal
import json
import re
import sqlite3
import threading
import uuid
import weakref

import duckdb

from .translate import bind_params, to_duckdb


class Row(tuple):
    """Tuple that can also be indexed by column name, like sqlite3.Row."""

    def __new__(cls, values, index):
        row = super().__new__(cls, values)
        row._index = index
        return row

    def __getitem__(self, key):
        if isinstance(key, str):
            return tuple.__getitem__(self, self._index[key])
        return tuple.__getitem__(self, key)

    def keys(self):
        return list(self._index)


def _json_default(v):
    # json.dumps calls this for values it can't encode. Bytes nested in a LIST/STRUCT use Datasette's
    # own JSON shape for binary; returning them unchanged would make json.dumps fail.
    if isinstance(v, (bytes, bytearray, memoryview)):
        return {"$base64": True, "encoded": base64.b64encode(bytes(v)).decode()}
    return _convert(v)


def _decimal(v: decimal.Decimal):
    """Keep DECIMALs exact: integers stay ints; a float only when it round-trips; otherwise text."""
    if v == v.to_integral_value():
        return int(v)
    f = float(v)
    return f if decimal.Decimal(repr(f)) == v else str(v)


def _convert(v):
    if v is None or isinstance(v, (str, int, float, bytes, bool)):
        return v
    if isinstance(v, dt.datetime):
        return v.isoformat(sep=" ")
    if isinstance(v, (dt.date, dt.time)):
        return v.isoformat()
    if isinstance(v, decimal.Decimal):
        return _decimal(v)
    if isinstance(v, uuid.UUID):
        return str(v)
    if isinstance(v, dt.timedelta):
        return str(v)
    if isinstance(v, (list, tuple, dict)):
        # Parquet LIST / STRUCT / MAP columns: render as JSON text, as SQLite JSON columns would be
        return json.dumps(v, default=_json_default, ensure_ascii=False)
    return str(v)


def _sqlite_error(e: Exception) -> Exception:
    """SQLite reports query failures as OperationalError; Datasette catches that type to show clean
    errors and to skip facet suggestions that don't apply. Mirror it."""
    if isinstance(e, duckdb.InterruptException):
        return sqlite3.OperationalError("interrupted")
    return sqlite3.OperationalError(str(e))


_PRAGMA = re.compile(r"""^\s*pragma\s+(\w+)\s*(?:\(\s*[\["']?([^\]"')]*)[\]"']?\s*\))?\s*;?\s*$""", re.I)


class Cursor:
    def __init__(self, conn: "Connection"):
        self._conn = conn
        self._cur = None
        # Each wrapper cursor gets its own DuckDB cursor: executing on a shared DuckDB connection
        # would replace the results another cursor is still reading.
        self._duck = None
        self._buffer = None
        self._index = {}
        self.description = None
        self.rowcount = -1

    def execute(self, sql, parameters=None):
        m = _PRAGMA.match(sql)
        if m and self._conn._catalog is not None:
            answer = self._conn._catalog.pragma(m.group(1).lower(), m.group(2))
            if answer is not None:
                columns, rows = answer
                self._cur, self._buffer = None, list(rows)
                self.description = [(c, None, None, None, None, None, None) for c in columns]
                self._index = {c: i for i, c in enumerate(columns)}
                return self
        self._buffer = None
        identifiers = self._conn._catalog.identifiers if self._conn._catalog is not None else frozenset()
        translated = to_duckdb(sql, identifiers)
        if self._duck is None:
            self._duck = self._conn._raw.cursor()
            self._conn._cursors.add(self)
        try:
            if self._conn._catalog is not None:
                self._conn._catalog.check_query(self._duck, translated)
            self._cur = self._duck.execute(translated, bind_params(translated, parameters))
        except duckdb.Error as e:
            raise _sqlite_error(e) from e
        self.description = self._cur.description
        self._index = {d[0]: i for i, d in enumerate(self.description or [])}
        return self

    def _rows(self, raw):
        return [Row([_convert(v) for v in r], self._index) for r in raw]

    def _from_buffer(self, fn):
        rows, self._buffer = self._buffer, []
        return rows

    def fetchone(self):
        if self._buffer is not None:
            if not self._buffer:
                return None
            return Row([_convert(v) for v in self._buffer.pop(0)], self._index)
        r = self._fetch(lambda: self._cur.fetchone())
        return Row([_convert(v) for v in r], self._index) if r is not None else None

    def fetchmany(self, size=1):
        if self._buffer is not None:
            rows, self._buffer = self._buffer[:size], self._buffer[size:]
            return self._rows(rows)
        return self._rows(self._fetch(lambda: self._cur.fetchmany(size)))

    def fetchall(self):
        return self._rows(self._fetch(lambda: self._cur.fetchall()))

    def _fetch(self, fn):
        if self._buffer is not None:
            return self._from_buffer(fn)
        if self._cur is None:
            return []
        try:
            return fn()
        except duckdb.Error as e:
            raise _sqlite_error(e) from e

    def __iter__(self):
        while True:
            r = self.fetchone()
            if r is None:
                return
            yield r

    def interrupt(self):
        if self._duck is not None:
            self._duck.interrupt()

    def close(self):
        if self._duck is not None:
            self._duck.close()
            self._duck = None


class Connection:
    """One per Datasette worker thread; all share a single in-memory DuckDB database."""

    def __init__(self, raw: duckdb.DuckDBPyConnection, catalog=None):
        self._raw = raw
        self._catalog = catalog
        self._cursors: "weakref.WeakSet[Cursor]" = weakref.WeakSet()
        self._watchdog = None
        self._stop = threading.Event()

    def cursor(self):
        return Cursor(self)

    def execute(self, sql, parameters=None):
        return self.cursor().execute(sql, parameters)

    # sqlite3 API bits Datasette touches
    def set_progress_handler(self, handler, n):
        """Datasette sets a handler that returns 1 once its time limit has passed. SQLite polls it
        during execution; DuckDB has no such hook, so a watchdog thread polls it and interrupts.
        The thread exists only while a query runs (Datasette clears the handler afterwards); a 20 ms
        poll keeps short limits (facet suggestions default to 50 ms) accurate at negligible cost."""
        if self._watchdog:
            self._stop.set()
            self._watchdog.join()
            self._watchdog = None
        if handler is None:
            return
        self._stop = threading.Event()

        def watch(stop=self._stop):
            while not stop.wait(0.02):
                if handler():
                    for cursor in list(self._cursors):
                        cursor.interrupt()
                    return

        self._watchdog = threading.Thread(target=watch, daemon=True)
        self._watchdog.start()

    def create_function(self, *a, **kw):
        pass  # plugins registering SQLite functions: not applicable to DuckDB

    def enable_load_extension(self, *a):
        pass

    def load_extension(self, *a):
        pass  # SQLite extensions don't apply to DuckDB; ignored so other plugins' setup can't break it

    def commit(self):
        pass

    def close(self):
        self.set_progress_handler(None, 0)
        self._raw.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False
