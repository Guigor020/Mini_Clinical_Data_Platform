from pathlib import Path
import duckdb

TABLES = {
    "patients": "patients.csv",
    "conditions": "conditions.csv",
    "medications": "medications.csv",
    "observations": "observations.csv",
}

def ingest_raw(con: duckdb.DuckDBPyConnection, data_dir: Path) -> dict[str, int]:
    """Load all 4 CSVs as raw strings with a 1-based CSV data row number."""
    raw_counts = {}
    for table, filename in TABLES.items():
        csv_path = (data_dir / filename).resolve()
        if not csv_path.exists():
            raise FileNotFoundError(f"Missing required file: {csv_path}")

        # all_varchar=true stops DuckDB from crashing or silently coercing bad inputs
        con.execute(f"""
            CREATE OR REPLACE TABLE raw_{table} AS
            SELECT
                row_number() OVER () AS row_num,
                *
            FROM read_csv(
                ?,
                header = true,
                all_varchar = true,
                ignore_errors = false
            )
        """, [str(csv_path)])

        count = con.execute(f"SELECT COUNT(*) FROM raw_{table}").fetchone()[0]
        raw_counts[filename] = count
    return raw_counts