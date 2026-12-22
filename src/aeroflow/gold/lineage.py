from pathlib import Path

import duckdb
import pyarrow.dataset as ds


def connect_lineage(batch: Path) -> duckdb.DuckDBPyConnection:
    # Explicit Arrow files prevent path globs and Hive directory names from
    # selecting other batches or overriding columns such as retained.
    lineage = ds.dataset([str(batch / "lineage.parquet")], format="parquet")
    connection = duckdb.connect()
    try:
        connection.register("lineage", lineage)
        connection.execute("""
            CREATE VIEW numbered_lineage AS
            SELECT *, row_number() OVER (
                PARTITION BY candidate_flight_key
                ORDER BY retained DESC, source_sha256, source_row
            ) AS candidate_position
            FROM lineage
        """)
    except Exception:
        connection.close()
        raise

    return connection
