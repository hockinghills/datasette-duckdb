"""Translate the SQLite-flavoured SQL that Datasette (and its users) write into DuckDB SQL.

The heavy lifting is sqlglot's sqlite -> duckdb transpiler. On top of it, a few targeted fixes for
the places where the two engines genuinely behave differently:

* double-quoted string literals ("????-??-*", "") that SQLite tolerates but DuckDB reads as identifiers
* json_type() returns 'ARRAY' in DuckDB but 'array' in SQLite (Datasette compares against lowercase)
* json_each() returns JSON-encoded values in DuckDB but plain values in SQLite
* GLOB / LIKE against non-text columns (timestamps, numbers): SQLite coerces, DuckDB needs a cast
* date(x) is NULL for non-dates in SQLite but an error in DuckDB's CAST: use TRY_CAST
* x != '' / x = '' on a non-text column: SQLite just compares, DuckDB fails converting '' -> compare as text
"""
from __future__ import annotations

import re
from functools import lru_cache

import sqlglot
from sqlglot import exp

# "literal" after an operator: SQLite treats an unknown double-quoted identifier as a string.
_DQ_LITERAL = re.compile(r'(?i)(\bglob\s+|\blike\s+|[=<>!]=?\s*)"([^"]*)"')
_IDENT_OK = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")

# Datasette's array facet: `json_each([inner].col) j join inner` (SQLite lets the table-valued
# function reference a table joined after it). DuckDB wants the table first, then a lateral unnest.
_ARRAY_FACET = re.compile(
    r"json_each\(\s*_inner\.(\[[^\]]+\]|\"[^\"]+\"|\w+)\s*\)\s+j\s+join\s+_inner\b",
    re.IGNORECASE,
)
# Generic `json_each(expr)` used as a table source, e.g. `select value from json_each(t.col)`.
_JSON_EACH = re.compile(r"\bjson_each\(\s*([^()]+?)\s*\)", re.IGNORECASE)


def _unquote_ident(s: str) -> str:
    if s[:1] in '["' and s[-1:] in ']"':
        return s[1:-1]
    return s


def _rename_inner(sql: str) -> str:
    """`inner` is a reserved word in DuckDB; Datasette uses it as a CTE name in facet SQL."""
    if not re.search(r"(?i)\bwith\s+inner\s+as\b", sql):
        return sql
    sql = re.sub(r"(?i)\bwith\s+inner\s+as\b", "with _inner as", sql)
    sql = sql.replace("[inner]", "_inner")
    sql = re.sub(r"(?i)\binner\.", "_inner.", sql)
    sql = re.sub(r"(?i)\b(join|from)\s+inner\b", r"\1 _inner", sql)
    return sql


def _pre(sql: str) -> str:
    def dq(m):
        op, body = m.group(1), m.group(2)
        if body == "" or not _IDENT_OK.match(body):
            return f"{op}'{body.replace(chr(39), chr(39) * 2)}'"
        return m.group(0)

    sql = _DQ_LITERAL.sub(dq, sql)
    sql = _rename_inner(sql)
    sql = _ARRAY_FACET.sub(
        lambda m: f"_inner, unnest(json_extract_string(_inner.\"{_unquote_ident(m.group(1))}\", '$[*]')) AS j(value)",
        sql,
    )
    sql = _JSON_EACH.sub(lambda m: f"(SELECT unnest(json_extract_string({m.group(1)}, '$[*]')) AS value)", sql)
    return sql


def _fix_tree(tree: exp.Expression) -> exp.Expression:
    def visit(node):
        # json_type(x) -> lower(json_type(x)) so 'ARRAY' compares equal to Datasette's 'array'
        if isinstance(node, (exp.JSONType,)) or (
            isinstance(node, exp.Anonymous) and str(node.this).lower() == "json_type"
        ):
            if not isinstance(node.parent, exp.Lower):
                return exp.Lower(this=node.copy())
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


@lru_cache(maxsize=4096)
def to_duckdb(sql: str) -> str:
    stripped = sql.strip()
    low = stripped.lower()
    # DuckDB understands these as-is (or they're DuckDB-native already)
    if low.startswith(("pragma ", "copy ", "attach ", "install ", "load ", "set ", "describe ", "summarize ")):
        return sql
    pre = _pre(sql)
    try:
        trees = sqlglot.parse(pre, read="sqlite")
    except sqlglot.errors.ParseError:
        # Not SQLite-parsable: maybe it's DuckDB-native SQL a user typed. Let DuckDB decide.
        return pre
    out = [_fix_tree(t).sql(dialect="duckdb") for t in trees if t is not None]
    return ";\n".join(out)


_PARAM = re.compile(r"\$([A-Za-z_][A-Za-z0-9_]*)")


def bind_params(sql: str, params):
    """Datasette passes a dict (named) or a sequence (positional '?')."""
    if params is None:
        return None
    if isinstance(params, dict):
        wanted = set(_PARAM.findall(sql))
        # Datasette's custom-SQL page passes every query-string arg; DuckDB rejects unused ones
        return {k: v for k, v in params.items() if k in wanted}
    return list(params)
