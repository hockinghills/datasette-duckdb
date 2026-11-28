"""Translate the SQLite-flavoured SQL that Datasette (and its users) write into DuckDB SQL.

The heavy lifting is sqlglot's sqlite -> duckdb transpiler. On top of it, a few targeted fixes for
the places where the two engines genuinely behave differently:

* double-quoted string literals ("????-??-*", "") that SQLite tolerates but DuckDB reads as identifiers
* json_each() / json_type(): DuckDB returns JSON-encoded values and its own type names, so they map
  to the sqlite_json_each / sqlite_json_type macros (database.py), which return what SQLite returns
* GLOB / LIKE against non-text columns (timestamps, numbers): SQLite coerces, DuckDB needs a cast
* date(x) is NULL for non-dates in SQLite but an error in DuckDB's CAST: use TRY_CAST;
  date(x, modifier, ...) with SQLite's common modifiers becomes interval arithmetic / date_trunc
* x != '' / x = '' on a non-text column: SQLite just compares, DuckDB fails converting '' -> compare as text
* `inner` is a reserved word in DuckDB; Datasette uses it as a CTE name

Text rewrites run on a masked copy of the SQL in which string literals and quoted identifiers are
replaced by placeholders, so nothing inside quotes is ever altered.

This module only translates. What a query may touch is enforced separately, by DuckDB's own
parser, in DuckDBDatabase.check_query.

Parameters: sqlglot turns SQLite's :name into DuckDB's $name, and leaves positional ? as is;
bind_params() matches Datasette's dict / sequence parameters to those two styles.
"""
from __future__ import annotations

import re
import sqlite3
from functools import lru_cache

import sqlglot
from sqlglot import exp

_IDENT_OK = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_OP_BEFORE = re.compile(r"(?i)(\bglob|\blike|[=<>!]=?)\s*$")

# Datasette's array facet: `json_each([inner].col) j join inner` (SQLite lets the table-valued
# function reference a table joined after it). DuckDB wants the table first, then a lateral call.
_ARRAY_FACET = re.compile(r"json_each\(\s*_inner\.(\w+|\x00\d+\x00)\s*\)\s+j\s+join\s+_inner\b", re.IGNORECASE)
_JSON_FN = re.compile(r"\bjson_(each|type)\s*\(", re.IGNORECASE)
_PLACEHOLDER = re.compile(r"\x00(\d+)\x00")


def _tokens(sql: str):
    """Split into (kind, text): 'str' for '...', 'dq' for "...", 'br' for [...], 'code' otherwise."""
    out, i, n, start = [], 0, len(sql), 0
    closers = {"'": "'", '"': '"', "[": "]"}
    kinds = {"'": "str", '"': "dq", "[": "br"}
    while i < n:
        ch = sql[i]
        if ch in closers:
            if start < i:
                out.append(("code", sql[start:i]))
            close, j = closers[ch], i + 1
            while j < n:
                if sql[j] == close:
                    if close != "]" and j + 1 < n and sql[j + 1] == close:  # '' or "" escape
                        j += 2
                        continue
                    break
                j += 1
            out.append((kinds[ch], sql[i:j + 1]))
            i = start = j + 1
            continue
        i += 1
    if start < n:
        out.append(("code", sql[start:]))
    return out


def _pre(sql: str, identifiers: frozenset) -> str:
    toks = _tokens(sql)

    # 1. "text" after a comparison / GLOB / LIKE that isn't a real column -> 'text' (SQLite's leniency)
    for i, (kind, text) in enumerate(toks):
        if kind != "dq":
            continue
        body = text[1:-1].replace('""', '"')
        prev = toks[i - 1][1] if i and toks[i - 1][0] == "code" else ""
        if _OP_BEFORE.search(prev) and body.lower() not in identifiers and (body == "" or not _IDENT_OK.match(body)):
            toks[i] = ("str", "'" + body.replace("'", "''") + "'")

    # 2. Mask everything quoted. [inner] and [plain_word] stay visible: the facet rewrite needs them,
    #    and a plain word can't contain a function call.
    masked, saved = [], []
    for kind, text in toks:
        if kind == "code" or (kind == "br" and _IDENT_OK.match(text[1:-1])):
            masked.append(text)
        else:
            saved.append(text)
            masked.append(f"\x00{len(saved) - 1}\x00")
    m = "".join(masked)

    # 3. Rewrites, decided on the whole (masked) statement
    if re.search(r"(?i)\bwith\s+inner\s+as\b", m):
        m = re.sub(r"(?i)\bwith\s+inner\s+as\b", "with _inner as", m)
        m = re.sub(r"(?i)\[inner\]", "_inner", m)
        m = re.sub(r"(?i)(?<![\w.\x00])inner\.", "_inner.", m)
        m = re.sub(r"(?i)\b(join|from)\s+inner\b(?!\s+join)", r"\1 _inner", m)

    def facet(match):
        col = match.group(1)
        ph = _PLACEHOLDER.fullmatch(col)
        name = saved[int(ph.group(1))][1:-1] if ph else col.strip("[]")
        return '_inner, sqlite_json_each(_inner."' + name.replace('"', '""') + '") AS j'

    m = re.sub(r"(?i)\[(\w+)\]", r"\1", m) if "json_each(" in m.lower() and "_inner" in m else m
    m = _ARRAY_FACET.sub(facet, m)
    m = _JSON_FN.sub(lambda x: f"sqlite_json_{x.group(1).lower()}(", m)

    # 4. Restore quoted text exactly as written
    return _PLACEHOLDER.sub(lambda x: saved[int(x.group(1))], m)


_MODIFIER = re.compile(r"^\s*([+-]?\s*\d+(?:\.\d+)?)\s+(day|month|year|hour|minute|second)s?\s*$", re.I)
_START_OF = re.compile(r"^\s*start\s+of\s+(day|month|year)\s*$", re.I)


def _date_with_modifiers(value: exp.Expression, modifiers: list[exp.Expression]) -> exp.Expression:
    """SQLite date(x, '+1 day', 'start of month', ...) -> DuckDB interval arithmetic / date_trunc."""
    ts = exp.TryCast(this=value.copy(), to=exp.DataType.build("TIMESTAMP"))
    for mod in modifiers:
        if not (isinstance(mod, exp.Literal) and mod.is_string):
            raise sqlite3.OperationalError("date() modifiers must be string literals")
        text = mod.this
        if (m := _MODIFIER.match(text)):
            amount = m.group(1).replace(" ", "")
            ts = exp.Add(this=ts, expression=sqlglot.parse_one(f"INTERVAL '{amount} {m.group(2).lower()}'", read="duckdb"))
        elif (m := _START_OF.match(text)):
            ts = exp.Anonymous(this="date_trunc", expressions=[exp.Literal.string(m.group(1).lower()), ts])
        else:
            raise sqlite3.OperationalError(
                f"date() modifier {text!r} is not supported; use ±N day|month|year|hour|minute|second or 'start of day|month|year'"
            )
    return exp.Cast(this=ts, to=exp.DataType.build("DATE"))


def _fix_tree(tree: exp.Expression) -> exp.Expression:
    def visit(node):
        # date(x, modifiers...): sqlglot keeps it as an anonymous DATE(...) call (or, in older
        # versions, stores the modifier in Date.zone); translate the modifiers instead of dropping them
        if isinstance(node, exp.Anonymous) and str(node.this).upper() == "DATE" and len(node.expressions) > 1:
            return _date_with_modifiers(node.expressions[0], node.expressions[1:])
        if isinstance(node, exp.Date) and node.this is not None:
            extra = [v for k, v in node.args.items() if k != "this" and v]
            extra = [e for v in extra for e in (v if isinstance(v, list) else [v])]
            if extra:
                return _date_with_modifiers(node.this, extra)
            # SQLite date(x): NULL when x isn't a date -> TRY_CAST(x AS DATE)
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
def to_duckdb(sql: str, identifiers: frozenset = frozenset()) -> str:
    """identifiers: lower-cased table and column names, so "quoted" names are never taken for strings."""
    pre = _pre(sql, identifiers)
    try:
        trees = sqlglot.parse(pre, read="sqlite")
    except (sqlglot.errors.ParseError, sqlglot.errors.TokenError):
        # Not SQLite-parsable (DuckDB-native SQL, or simply malformed): hand the original to DuckDB,
        # which either runs it or reports a normal SQL error. check_query still applies.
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
