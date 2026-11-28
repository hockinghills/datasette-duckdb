# datasette-duckdb

Browse Parquet files and SQLite databases together in Datasette, through DuckDB: one Datasette
database, one SQL dialect, joins across both formats.

A rewrite of the approach in `datasette-parquet` (last released 2023, broken on current DuckDB).
Built and tested against **Datasette 0.65.6** and **DuckDB 1.5.6 / 2.0.1**.

## Configure

```yaml
# metadata.yml
plugins:
  datasette-duckdb:
    inventory:                          # the database name in Datasette
      parquet:                          # table -> file or glob; hive partitions (month=2022-01/) become columns
        records: /data/records/**/*.parquet
      attach:                           # SQLite files: their tables and views appear in the same database
        archive: /data/archive.db
      exclude: [nodes, edges]           # names not to expose
      primary_keys: {records: id}       # default: an `id` column, else (filename, file_row_number)
      foreign_keys:                     # links Parquet can't declare; SQLite FKs are read automatically
        records: {document_id: documents.id}
      settings: {memory_limit: 8GB, threads: 4}   # any DuckDB SET option
```

```bash
pip install -e .
datasette serve -m metadata.yml
```

## How it works

| Piece | What it does |
|---|---|
| `database.py` | A `Database` subclass. Answers Datasette's introspection (tables, columns, keys, foreign keys, views) from DuckDB's catalog and the config, instead of faking SQLite's system tables |
| `connection.py` | A sqlite3-shaped connection: rows by index and name, value conversion, DuckDB errors re-raised as `sqlite3.OperationalError`, Datasette's time limit implemented with DuckDB `interrupt()`, and the few SQLite PRAGMAs Datasette sends answered from the catalog |
| `translate.py` | SQLite → DuckDB SQL via sqlglot, plus fixes where the engines really differ (below) |

## Feature status

| Feature | Status | Notes |
|---|---|---|
| Table, row, database and index pages | ✅ | |
| Filters: exact, contains, gt/lt, in, isnull, glob, date, arraycontains | ✅ | GLOB/LIKE on non-text columns are cast to text, as SQLite does implicitly |
| Column facets and suggestions | ✅ | |
| Date facets (`_facet_date`) | ✅ | Was disabled in datasette-parquet. `date(x)` → `TRY_CAST(x AS DATE)` keeps SQLite's NULL-on-non-date |
| Array facets and `arraycontains` | ✅ | Was disabled. Works on JSON-text arrays **and** native Parquet LIST columns. `json_each` → `unnest(json_extract_string(...))`, `json_type` lowercased |
| Keyset pagination | ✅ | Tables report as tables (not views), so deep pages stay fast |
| Foreign-key labels, incoming FK counts | ✅ | From SQLite FKs and the `foreign_keys` config |
| CSV export, streaming all rows | ✅ | |
| Custom SQL, named parameters, canned queries | ✅ | SQLite-style SQL is translated; DuckDB-native SQL also works |
| Joins across Parquet and SQLite | ✅ | |
| Query time limits | ✅ | Was missing (unsafe for public instances). `sql_time_limit_ms` and `_timelimit` interrupt DuckDB |
| Hive partition columns as filters | ✅ | |
| Full-text search (`_search`) | ❌ | SQLite FTS5 can't be queried through DuckDB. Options: DuckDB's `fts` extension, or serve search from the SQLite database directly |
| Writes (insert/update, write API) | ❌ | Read-only by design. Edit curated data in the SQLite file (or mount it in Datasette on its own) |
| Datasette 1.0 alphas | ? | Untested; the 1.0 plugin API is still changing |
| Watching a directory for new files | ❌ | Restart to pick up new Parquet files (globs are re-read on start) |

## Tests

```bash
pip install -e ".[test]" && pytest
```

Builds a small hive-partitioned Parquet dataset (timestamps, LIST column, JSON-text arrays) and a
SQLite file (PK table, rowid table, view, FTS table, foreign keys), then exercises every feature above.
