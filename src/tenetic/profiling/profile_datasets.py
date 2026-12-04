"""
Step 1A: Comscore Dataset Profiler
Scans raw CSV files in data/raw/, profiles schemas, null rates, duplicates,
cardinality, and date ranges, and outputs a JSON/Markdown profiling report.
"""

import json
import logging
from pathlib import Path
from typing import Any, Dict

import duckdb

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger(__name__)

RAW_DATA_DIR = Path("data/raw")
OUTPUT_REPORT_PATH = Path("docs/profiling_summary.json")

EXPECTED_FILES = [
    "raw_comscore_properties.csv",
    "raw_comscore_geography.csv",
    "raw_comscore_platforms.csv",
    "raw_comscore_audience_monthly.csv",
    "raw_comscore_panel_sessions.csv",
]


def profile_csv_with_duckdb(con: duckdb.DuckDBPyConnection, csv_path: Path) -> Dict[str, Any]:
    """Profiles a single CSV file out-of-core using DuckDB SQL."""
    file_str = str(csv_path.resolve()).replace("\\", "/")
    logger.info(f"Profiling {csv_path.name}...")

    # Load view without exhausting RAM on 30MB+ CSVs
    con.execute(f"""
        CREATE OR REPLACE TEMP VIEW current_table AS
        SELECT * FROM read_csv_auto('{file_str}', header=true, ignore_errors=false);
    """)

    row_count = con.execute("SELECT COUNT(*) FROM current_table;").fetchone()[0]
    exact_dups = con.execute("""
        SELECT COUNT(*) - COUNT(DISTINCT *) FROM (
            SELECT COLUMNS(*) FROM current_table
        );
    """).fetchone()[0]

    schema_info = con.execute("DESCRIBE current_table;").fetchall()
    columns_profile = []

    for col_name, col_type, *_ in schema_info:
        quoted_col = f'"{col_name}"'
        stats = con.execute(f"""
            SELECT
                COUNT({quoted_col}) AS non_null_count,
                COUNT(*) - COUNT({quoted_col}) AS null_count,
                COUNT(DISTINCT {quoted_col}) AS distinct_count,
                CAST(MIN({quoted_col}) AS VARCHAR) AS min_val,
                CAST(MAX({quoted_col}) AS VARCHAR) AS max_val
            FROM current_table;
        """).fetchone()

        non_null, nulls, distinct_cnt, min_v, max_v = stats
        null_pct = round((nulls / row_count) * 100, 2) if row_count > 0 else 0.0
        is_candidate_pk = (row_count > 0) and (nulls == 0) and (distinct_cnt == row_count)

        columns_profile.append({
            "column_name": col_name,
            "inferred_type": col_type,
            "non_null_count": non_null,
            "null_count": nulls,
            "null_percentage": null_pct,
            "distinct_count": distinct_cnt,
            "is_candidate_primary_key": is_candidate_pk,
            "min_value": min_v,
            "max_value": max_v,
        })

    return {
        "file_name": csv_path.name,
        "row_count": row_count,
        "exact_duplicate_rows": exact_dups,
        "column_count": len(columns_profile),
        "columns": columns_profile,
    }


def run_profiling() -> None:
    if not RAW_DATA_DIR.exists():
        raise FileNotFoundError(f"Directory not found: {RAW_DATA_DIR.resolve()}")

    con = duckdb.connect(database=":memory:")
    report: Dict[str, Any] = {"datasets": {}}

    for filename in EXPECTED_FILES:
        file_path = RAW_DATA_DIR / filename
        if not file_path.exists():
            logger.warning(f"Missing expected dataset: {file_path}")
            continue
        report["datasets"][filename] = profile_csv_with_duckdb(con, file_path)

    OUTPUT_REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    with open(OUTPUT_REPORT_PATH, "w", encoding="utf-8") as f:
        json.dump(report, f, indent=2)

    logger.info(f"Profiling complete. Report saved to {OUTPUT_REPORT_PATH}")


if __name__ == "__main__":
    run_profiling()
