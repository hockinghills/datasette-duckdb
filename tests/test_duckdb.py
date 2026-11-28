import sqlite3

import duckdb
import pytest
from datasette.app import Datasette


@pytest.fixture(scope="module")
def ds(tmp_path_factory):
    d = tmp_path_factory.mktemp("data")
    # SQLite side: a table with a PK, a table without one (rowid), a view, an FTS table, a foreign key
    lite = sqlite3.connect(d / "side.db")
    lite.executescript("""
        CREATE TABLE docs (id INTEGER PRIMARY KEY, title TEXT, domain TEXT);
        INSERT INTO docs VALUES (1, 'First doc', 'a.com'), (2, 'Second doc', 'b.org'), (3, 'Third', NULL);
        CREATE TABLE links (source INTEGER REFERENCES docs(id), target INTEGER REFERENCES docs(id), kind TEXT);
        INSERT INTO links VALUES (1, 2, 'cites'), (2, 3, 'cites'), (3, 1, 'replies');
        CREATE VIEW link_kinds AS SELECT kind, count(*) AS n FROM links GROUP BY kind;
        CREATE VIRTUAL TABLE docs_fts USING fts5(title, content='docs', content_rowid='id');
        CREATE TABLE docs_fts_archive (id INTEGER PRIMARY KEY, note TEXT);  -- not an FTS shadow table
        INSERT INTO docs_fts_archive VALUES (1, 'kept');
        CREATE TABLE spaced (id INTEGER PRIMARY KEY, "left column" TEXT, "right column" TEXT);
        INSERT INTO spaced VALUES (1, 'a', 'a'), (2, 'a', 'b');
        CREATE TABLE pairs (a INTEGER, b INTEGER, PRIMARY KEY (a, b));
        INSERT INTO pairs VALUES (1, 1);
        CREATE TABLE pair_refs (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, doc INTEGER REFERENCES docs(id) ON DELETE CASCADE,
                                FOREIGN KEY (a, b) REFERENCES pairs(a, b));
        INSERT INTO pair_refs VALUES (1, 1, 1, 1);
    """)
    lite.commit(); lite.close()
    # Parquet side: hive-partitioned records with timestamps and a native LIST column; a file with no id
    c = duckdb.connect()
    c.execute(f"""COPY (
        SELECT i AS id, 1 + (i % 3) AS doc_id, 'user' || (i % 4) AS author,
               TIMESTAMP '2022-01-01' + INTERVAL (i * 7) HOUR AS created_at,
               CASE WHEN i % 2 = 0 THEN ['x', 'y'] ELSE ['y'] END AS tags,
               '["p","q"]' AS tags_json,
               strftime(TIMESTAMP '2022-01-01' + INTERVAL (i * 7) HOUR, '%Y-%m') AS month
        FROM range(1, 301) t(i))
      TO '{d}/records' (FORMAT parquet, PARTITION_BY (month))""")
    c.execute(f"COPY (SELECT range AS n, 'v' || range AS label FROM range(5)) TO '{d}/nokey.parquet' (FORMAT parquet)")
    c.execute(f"""COPY (SELECT 1 AS id, CAST('12345678901234567890123' AS DECIMAL(38,0)) AS big, CAST(1.10 AS DECIMAL(10,2)) AS small,
                       CAST(0.1 AS DECIMAL(38,30)) AS precise, [CAST('\\x00\\xff' AS BLOB)] AS blobs)
                 TO '{d}/typed.parquet' (FORMAT parquet)""")
    (d / "secret.txt").write_text("do not serve me")
    (d / "odd?name#.db").write_bytes((d / "side.db").read_bytes())
    metadata = {"plugins": {"datasette-duckdb": {"inv": {
        "parquet": {"records": f"{d}/records/**/*.parquet", "nokey": f"{d}/nokey.parquet", "typed": f"{d}/typed.parquet"},
        "attach": {"side": str(d / "side.db"), "odd": str(d / "odd?name#.db")},
        "exclude": ["pairs"],
        "primary_keys": {"records": "id", "typed": "id"},
        "foreign_keys": {"records": {"doc_id": "docs.id"}},
    }}}}
    ds = Datasette(metadata=metadata, settings={"sql_time_limit_ms": 3000})
    ds._test_dir = d
    return ds


async def get(ds, path, status=200):
    r = await ds.client.get(path)
    assert r.status_code == status, (path, r.status_code, r.text[:500])
    return r


@pytest.mark.asyncio
async def test_lists_tables_and_views(ds):
    data = (await get(ds, "/inv.json")).json()
    tables = {t["name"]: t for t in data["tables"]}
    assert {"records", "nokey", "docs", "links", "docs_fts_archive"} <= set(tables)
    assert not {n for n in tables if n.startswith("docs_fts") and n != "docs_fts_archive"}  # FTS + shadows hidden
    assert tables["records"]["primary_keys"] == ["id"]
    assert tables["nokey"]["primary_keys"] == ["filename", "file_row_number"]
    assert tables["links"]["primary_keys"] == []  # rowid table
    assert [v["name"] for v in data["views"]] == ["link_kinds"]


@pytest.mark.asyncio
async def test_html_pages(ds):
    for path in ["/", "/inv", "/inv/records", "/inv/records/5", "/inv/docs", "/inv/docs/1",
                 "/inv/links", "/inv/links/1", "/inv/link_kinds", "/inv/nokey"]:
        await get(ds, path)


@pytest.mark.asyncio
async def test_rows_types_and_labels(ds):
    row = (await get(ds, "/inv/records/5.json?_shape=array")).json()[0]
    assert row["created_at"] == "2022-01-02 11:00:00"
    assert row["tags"] == '["y"]'  # LIST rendered as JSON text
    labelled = (await get(ds, "/inv/records.json?id=5&_labels=on&_shape=array")).json()[0]
    assert labelled["doc_id"] == {"value": 3, "label": "Third"}


@pytest.mark.asyncio
async def test_filters(ds):
    q = lambda s: get(ds, f"/inv/records.json?_shape=array&_size=max&{s}")
    assert len((await q("doc_id=1")).json()) == 100
    assert len((await q("author__contains=er3")).json()) == 75
    assert len((await q("id__gt=290")).json()) == 10
    assert len((await q("created_at__date=2022-01-02")).json()) == 3
    assert len((await q("author__glob=user[12]")).json()) == 150
    assert len((await q("author__in=user1,user2")).json()) == 150
    assert len((await q("tags__arraycontains=x")).json()) == 150
    assert len((await q("tags_json__arraycontains=q")).json()) == 300
    assert len((await q("month=2022-02")).json()) > 0  # hive partition column


@pytest.mark.asyncio
async def test_facets(ds):
    d = (await get(ds, "/inv/records.json?_facet=author&_facet_date=created_at&_facet_array=tags&_size=0")).json()
    fr = d["facet_results"]
    assert {r["value"]: r["count"] for r in fr["author"]["results"]} == {"user0": 75, "user1": 75, "user2": 75, "user3": 75}
    assert fr["created_at"]["results"][0]["count"] == 4
    assert {r["value"]: r["count"] for r in fr["tags"]["results"]} == {"y": 300, "x": 150}
    suggested = {s["name"] for s in d["suggested_facets"]}
    assert "doc_id" in suggested or "author" in suggested


@pytest.mark.asyncio
async def test_keyset_pagination(ds):
    seen, nxt = [], None
    for _ in range(4):
        path = "/inv/records.json?_sort=created_at&_size=7" + (f"&_next={nxt}" if nxt else "")
        d = (await get(ds, path)).json()
        seen += [r[0] for r in d["rows"]]
        nxt = d["next"]
    assert seen == list(range(1, 29))
    assert "," in nxt  # keyset token (value,pk), not an offset


@pytest.mark.asyncio
async def test_custom_sql_join_across_formats(ds):
    sql = "select d.title, count(*) as n from records r join docs d on d.id = r.doc_id where r.author = :a group by 1 order by 1"
    rows = (await get(ds, f"/inv.json?sql={sql}&a=user0&_shape=array")).json()
    assert rows == [{"title": "First doc", "n": 25}, {"title": "Second doc", "n": 25}, {"title": "Third", "n": 25}]


@pytest.mark.asyncio
async def test_foreign_key_tables(ds):
    fks = (await get(ds, "/inv/docs/1.json?_extras=foreign_key_tables")).json()["foreign_key_tables"]
    counts = {(f["other_table"], f["other_column"]): f["count"] for f in fks}
    assert counts[("records", "doc_id")] == 100
    assert counts[("links", "source")] == 1


@pytest.mark.asyncio
async def test_csv(ds):
    r = await get(ds, "/inv/records.csv?doc_id=2&_size=max")
    assert r.text.count("\n") == 101


@pytest.mark.asyncio
async def test_bad_sql_is_clean_error(ds):
    r = await get(ds, "/inv.json?sql=select+nope+from+records", status=400)
    assert "nope" in r.json()["error"]


@pytest.mark.asyncio
async def test_time_limit(ds):
    heavy = "select count(*) from range(100000000) a, range(1000) b"
    r = await get(ds, f"/inv.json?sql={heavy}&_timelimit=100", status=400)
    assert "too long" in r.text


@pytest.mark.asyncio
async def test_read_only(ds):
    r = await ds.client.get("/inv.json?sql=delete+from+records")
    assert r.status_code == 400


async def sql(ds, query, status=200, **params):
    r = await ds.client.get("/inv.json", params={"sql": query, "_shape": "array", **params})
    assert r.status_code == status, (query, r.status_code, r.text[:300])
    return r.json()


@pytest.mark.asyncio
@pytest.mark.parametrize("query", [
    "select * from read_csv('{d}/secret.txt')",
    "select * from read_text('{d}/secret.txt')",
    "select * from read_text('/etc/passwd')",
    "select * from read_parquet('/etc/*.parquet')",
])
async def test_files_outside_configured_data_are_blocked(ds, query):
    r = await ds.client.get("/inv.json", params={"sql": query.format(d=ds._test_dir), "_shape": "array"})
    assert r.status_code == 400
    assert "do not serve me" not in r.text and "root:" not in r.text


@pytest.mark.asyncio
async def test_lockdown_cannot_be_undone_from_sql(ds):
    r = await ds.client.get("/inv.json", params={"sql": "select set_config('enable_external_access', 'true')"})
    assert r.status_code == 400
    # configured data still readable after lockdown
    assert (await sql(ds, "select count(*) as n from records"))[0]["n"] == 300


@pytest.mark.asyncio
async def test_quoted_identifiers_are_not_strings(ds):
    rows = await sql(ds, 'select id from spaced where "left column" = "right column"')
    assert rows == [{"id": 1}]


@pytest.mark.asyncio
async def test_string_literals_are_never_rewritten(ds):
    rows = await sql(ds, "select 'with inner as' as a, 'json_each(x)' as b, 'json_type(y)' as c")
    assert rows == [{"a": "with inner as", "b": "json_each(x)", "c": "json_type(y)"}]


@pytest.mark.asyncio
async def test_json_each_keeps_sqlite_columns_and_types(ds):
    rows = await sql(ds, "select key, value, type from json_each('[10, \"x\", [1], true]')")
    assert [(r["key"], r["value"], r["type"]) for r in rows] == [
        ("0", "10", "integer"), ("1", "x", "text"), ("2", "[1]", "array"), ("3", "1", "true")]
    assert (await sql(ds, "select json_type('[1]') as t"))[0]["t"] == "array"


@pytest.mark.asyncio
async def test_exact_decimals_and_nested_binary(ds):
    row = (await get(ds, "/inv/typed/1.json?_shape=array")).json()[0]
    assert row["big"] == 12345678901234567890123
    assert row["small"] == 1.1
    assert row["precise"] == "0.100000000000000000000000000000" or row["precise"] == 0.1
    assert row["blobs"] == '[{"$base64": true, "encoded": "AP8="}]'


@pytest.mark.asyncio
async def test_composite_foreign_keys_skipped_and_actions_read(ds):
    table = (await get(ds, "/inv.json")).json()["tables"]
    pair_refs = next(t for t in table if t["name"] == "pair_refs")
    assert [(f["column"], f["other_table"]) for f in pair_refs["foreign_keys"]["outgoing"]] == [("doc", "docs")]
    columns, rows = ds.databases["inv"].pragma("foreign_key_list", "pair_refs")
    assert [dict(zip(columns, r))["on_delete"] for r in rows] == ["CASCADE"]


@pytest.mark.asyncio
async def test_parquet_without_configured_key_uses_file_row(ds):
    data = (await get(ds, "/inv.json")).json()
    assert {t["name"]: t["primary_keys"] for t in data["tables"]}["nokey"] == ["filename", "file_row_number"]


def test_bad_foreign_key_config_is_explained(tmp_path):
    import duckdb as _d
    _d.connect().execute(f"COPY (SELECT 1 AS id) TO '{tmp_path}/x.parquet' (FORMAT parquet)")
    from datasette_duckdb.database import DuckDBDatabase
    with pytest.raises(ValueError, match="expected 'table.column'"):
        DuckDBDatabase(Datasette(), "x", {"parquet": {"x": f"{tmp_path}/x.parquet"}, "foreign_keys": {"x": {"id": "nodot"}}})


# ---------- round 2 of review ----------

@pytest.mark.asyncio
@pytest.mark.parametrize("query", [
    "select 1; drop view records",
    "select 1; copy (select 42) to '{d}/records/month=2022-01/data_0.parquet' (format csv)",
    "select 1 as x; create table t2 as select 1",
    "select * from side.main.pairs",            # excluded table, reached through the attached catalog
    "select * from side.pairs",
    "select * from '{d}/nokey.parquet'",          # replacement scan of a file
    "select * from sqlite_scan('{d}/side.db', 'pairs')",
    "select * from duckdb_settings()",
    "select current_setting('allowed_paths') as p",
])
async def test_only_single_selects_over_exposed_tables(ds, query):
    r = await ds.client.get("/inv.json", params={"sql": query.format(d=ds._test_dir), "_shape": "array"})
    assert r.status_code == 400, r.text[:300]
    # and nothing was changed
    assert (await sql(ds, "select count(*) as n from records"))[0]["n"] == 300


@pytest.mark.asyncio
async def test_allowed_query_shapes_still_work(ds):
    rows = await sql(ds, "with x as (select id from records where id < 3) select x.id, s.v from x, "
                         "(select 1 as v) s join range(1) r on true, generate_series(1, 1) g order by 1")
    assert [r["id"] for r in rows] == [1, 2]
    assert (await sql(ds, "select count(*) as n from docs_fts_archive"))[0]["n"] == 1


@pytest.mark.asyncio
async def test_cursors_on_one_connection_are_independent(ds):
    db = ds.databases["inv"]
    def run(conn):
        a = conn.execute("select 1 as a")
        b = conn.execute("select 2 as b, 3 as c")
        return a.fetchone(), b.fetchone()
    a, b = await db.execute_fn(run)
    assert (tuple(a), a.keys(), tuple(b)) == ((1,), ["a"], (2, 3))


@pytest.mark.asyncio
async def test_date_modifiers(ds):
    rows = await sql(ds, "select date('2022-01-31', '+1 day') as a, date('2022-01-31', '+1 month', 'start of month') as b, "
                         "date('2022-03-15 10:00:00', '-1 year') as c, date('not a date') as d")
    assert rows == [{"a": "2022-02-01", "b": "2022-02-01", "c": "2021-03-15", "d": None}]
    r = await ds.client.get("/inv.json", params={"sql": "select date('2022-01-01', 'weekday 0')"})
    assert r.status_code == 400 and "not supported" in r.text


@pytest.mark.asyncio
async def test_inner_cte_with_literal_inside(ds):
    rows = await sql(ds, "with inner as (select id, 'x' as tag from records where id < 3) select [inner].id from inner order by 1")
    assert [r["id"] for r in rows] == [1, 2]


@pytest.mark.asyncio
async def test_function_names_inside_quoted_identifiers_untouched(ds):
    rows = await sql(ds, 'select 1 as "json_type(tags)", 2 as [json_each(x)]')
    assert rows == [{"json_type(tags)": 1, "json_each(x)": 2}]


@pytest.mark.asyncio
async def test_unterminated_string_is_a_clean_error(ds):
    r = await ds.client.get("/inv.json", params={"sql": "select 'unfinished"})
    assert r.status_code == 400


@pytest.mark.asyncio
async def test_sqlite_filename_with_uri_characters(ds):
    data = (await get(ds, "/inv.json")).json()
    assert "docs" in {t["name"] for t in data["tables"]}  # 'odd?name#.db' attached and introspected without error
