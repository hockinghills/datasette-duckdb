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
    metadata = {"plugins": {"datasette-duckdb": {"inv": {
        "parquet": {"records": f"{d}/records/**/*.parquet", "nokey": f"{d}/nokey.parquet"},
        "attach": {"side": str(d / "side.db")},
        "foreign_keys": {"records": {"doc_id": "docs.id"}},
    }}}}
    return Datasette(metadata=metadata, settings={"sql_time_limit_ms": 3000})


async def get(ds, path, status=200):
    r = await ds.client.get(path)
    assert r.status_code == status, (path, r.status_code, r.text[:500])
    return r


@pytest.mark.asyncio
async def test_lists_tables_and_views(ds):
    data = (await get(ds, "/inv.json")).json()
    tables = {t["name"]: t for t in data["tables"]}
    assert {"records", "nokey", "docs", "links"} <= set(tables)
    assert "docs_fts" not in tables  # FTS internals not exposed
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
