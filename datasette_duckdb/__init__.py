"""datasette-duckdb: serve Parquet files and attached SQLite databases through DuckDB, in Datasette.

Configure in metadata.yml (Datasette 0.65) under plugins:

    plugins:
      datasette-duckdb:
        inventory:                       # database name in Datasette
          parquet:                       # table name -> file or glob (hive partitions supported)
            records: /data/records/**/*.parquet
          attach:                        # SQLite files whose tables/views appear in this database
            archive: /data/archive.db
          exclude: [nodes, edges]        # names not to expose
          primary_keys: {records: id}    # default: an `id` column, else (filename, file_row_number)
          foreign_keys:                  # add links Parquet can't declare itself
            records: {document_id: documents.id}
          settings: {memory_limit: 4GB, threads: 4}   # any DuckDB SET option
"""
from datasette import hookimpl

from .database import DuckDBDatabase


@hookimpl
def startup(datasette):
    config = datasette.plugin_config("datasette-duckdb") or {}
    for name, db_config in config.items():
        datasette.add_database(DuckDBDatabase(datasette, name, db_config), name=name)
