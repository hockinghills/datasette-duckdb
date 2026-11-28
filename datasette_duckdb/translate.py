"""Translate the SQLite-flavoured SQL that Datasette (and its users) write into DuckDB SQL.

The heavy lifting is sqlglot's sqlite -> duckdb transpiler. On top of it, a few targeted fixes for
the places where the two engines genuinely behave differently:

* double-quoted string literals ("????-??-*", "") that SQLite tolerates but DuckDB reads as identifiers
* json_each() / json_type(): DuckDB returns JSON-encoded values and its own type names, so they map
  to the sqlite_json_each / sqlite_json_type macros (database.py), which return what SQLite returns
* GLOB / LIKE against non-text columns (timestamps, numbers): SQLite coerces, DuckDB needs a cast
* date(x) is NULL for non-dates in SQLite but an error in DuckDB's CAST: use TRY_CAST
* x != '' / x = '' on a non-text column: SQLite just compares, DuckDB fails converting '' -> compare as text
* `inner` is a reserved word in DuckDB; Datasette uses it as a CTE name

Textual rewrites run only outside string literals, so values inside quotes are never altered.

Parameters: sqlglot turns SQLite's :name into DuckDB's $name, and leaves positional ? as is;
bind_params() matches Datasette's dict / sequence parameters to those two styles.
"""
from __future__ import annotations

import re
from functools import lru_cache

import sqlglot
from sqlglot import exp

_IDENT_OK = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
# "text" after an operator. SQLite treats a double-quoted word that isn't a column as a string.
_DQ_AFTER_OP = re.compile(r'(?i)(\bglob\s+|\blike\s+|[=<>!]=?\s*)"([^"]*)"')

# Datasette's array facet: `json_each([inner].col) j join inner` (SQLite lets the table-valued
# function reference a table joined after it). DuckDB wants the table first, then a lateral call.
_ARRAY_FACET = re.compile(
    r"json_each\(\s*_inner\.(\[[^\]]+\]|\"[^\"]+\"|\w+)\s*\)\s+j\s+join\s+_inner\b", re.IGNORECASE
)
_JSON_FN = re.compile(r"\bjson_(each|type)\s*\(", re.IGNORECASE)


def _split_literals(sql: str):
    """Return (is_literal, text) chunks, where literals are '...' strings (with '' escapes)."""
    out, i, n = [], 0, len(sql)
    while i < n:
        j = sql.find("'", i)
        if j == -1:
            out.append((False, sql[i:]))
            break
        out.append((False, sql[i:j]))
        k = j + 1
        while k < n:
            if sql[k] == "'":
                if k + 1 < n and sql[k + 1] == "'":
                    k += 2
                    continue
                break
            k += 1
        out.append((True, sql[j:k + 1]))
        i = k + 1
    return out


def _outside_literals(sql: str, fn) -> str:
    return "".join(text if lit else fn(text) for lit, text in _split_literals(sql))


def _unquote_ident(s: str) -> str:
    if s[:1] in '["' and s[-1:] in ']"':
        return s[1:-1]
    return s


def _pre(sql: str, identifiers: frozenset) -> str:
    def dq(m):
        op, body = m.group(1), m.group(2)
        if body.lower() in identifiers:
            return m.group(0)  # a real column or table: keep it an identifier
        if body == "" or not _IDENT_OK.match(body):
            return f"{op}'{body.replace(chr(39), chr(39) * 2)}'"
        return m.group(0)

    def rewrite(chunk: str) -> str:
        chunk = _DQ_AFTER_OP.sub(dq, chunk)
        if re.search(r"(?i)\bwith\s+inner\s+as\b", chunk):
            chunk = re.sub(r"(?i)\bwith\s+inner\s+as\b", "with _inner as", chunk)
            chunk = chunk.replace("[inner]", "_inner")
            chunk = re.sub(r"(?i)(?<![\w.])inner\.", "_inner.", chunk)
            chunk = re.sub(r"(?i)\b(join|from)\s+inner\b(?!\s+join)", r"\1 _inner", chunk)
        chunk = _ARRAY_FACET.sub(
            lambda m: f'_inner, sqlite_json_each(_inner."{_unquote_ident(m.group(1))}") AS j', chunk
        )
        return _JSON_FN.sub(lambda m: f"sqlite_json_{m.group(1).lower()}(", chunk)

    return _outside_literals(sql, rewrite)


def _fix_tree(tree: exp.Expression) -> exp.Expression:
    def visit(node):
        # SQLite date(x): NULL when x isn't a date -> TRY_CAST(x AS DATE)
        if isinstance(node, exp.Date) and len(node.expressions) == 0 and node.this is not None:
            return exp.TryCast(this=node.this.copy(), to=exp.DataType.build("DATE"))
        # x = '' / x != '' with x possibly non-text -> CAST(x AS VARCHAR) = ''
        if isinstance(node, (exp.EQ, exp.NEQ)):
            for side, other in (("this", "expression"), ("expression", "this")):
                lit, col = node.args.get(side), node.args.get(other)
                if isinstance(lit, exp.Literal) and lit.is_string and lit.this == "" and isinstance(col, exp.Column):
                    node.set(other, exp.Cast(this=col.copy(), to=exp.DataType.build("VARCHAR")))
        # x GLOB/LIKE 'pattern' where x might not be text -> CAST(x AS VARCHAR)
        if isinstance(node, (exp.Glob, exp.Like, exp.ILike)):
            left = node.this
            if not isinstance(left, (exp.Literal, exp.Cast)):
                node.set("this", exp.Cast(this=left.copy(), to=exp.DataType.build("VARCHAR")))
        return node

    return tree.transform(visit)


_PASSTHROUGH = ("pragma ", "copy ", "attach ", "install ", "load ", "set ", "describe ", "summarize ")


@lru_cache(maxsize=4096)
def to_duckdb(sql: str, identifiers: frozenset = frozenset()) -> str:
    """identifiers: lower-cased table and column names, so "quoted" names are never taken for strings."""
    if sql.strip().lower().startswith(_PASSTHROUGH):
        return sql
    pre = _pre(sql, identifiers)
    try:
        trees = sqlglot.parse(pre, read="sqlite")
    except sqlglot.errors.ParseError:
        # Not SQLite-parsable: most likely DuckDB-native SQL a user typed. Hand it to DuckDB untouched.
        return sql
    return ";\n".join(_fix_tree(t).sql(dialect="duckdb") for t in trees if t is not None)


_PARAM = re.compile(r"\$([A-Za-z_][A-Za-z0-9_]*)")


def bind_params(sql: str, params):
    """Datasette passes a dict (named, :name -> $name after translation) or a sequence (positional ?)."""
    if params is None:
        return None
    if isinstance(params, dict):
        wanted = set(_PARAM.findall(sql))
        # Datasette's custom-SQL page passes every query-string arg; DuckDB rejects unused ones
        return {k: v for k, v in params.items() if k in wanted}
    return list(params)
