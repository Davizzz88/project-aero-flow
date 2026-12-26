from pathlib import Path

import duckdb
import pyarrow.dataset as ds


def connect_lineage(
    batch: Path, *, check_unique: bool = True
) -> duckdb.DuckDBPyConnection:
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
        if check_unique:
            use_unique_positions(connection)
    except Exception:
        connection.close()
        raise

    return connection


def use_unique_positions(connection: duckdb.DuckDBPyConnection) -> bool:
    """Replace the window only when every full-batch partition has one row.

    Check before filtering. GROUP BY treats repeated NULL keys as a partition
    just like row_number(). Leave the ordered view intact on any repetition.
    """
    duplicate = connection.execute("""
        SELECT 1 FROM lineage
        GROUP BY candidate_flight_key HAVING count(*) > 1 LIMIT 1
    """).fetchone()
    if duplicate is None:
        connection.execute("""
            CREATE OR REPLACE VIEW numbered_lineage AS
            SELECT *, 1::BIGINT AS candidate_position FROM lineage
        """)
        return True
    return False
