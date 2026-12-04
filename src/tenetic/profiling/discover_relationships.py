"""
Step 1B: Entity Relationship & Referential Integrity Discovery
Identifies shared join keys across dimension and fact CSVs, detects orphan keys,
and verifies grain uniqueness to prevent fan-out joins in Silver/Gold layers.
"""

import json
import logging
from pathlib import Path
from typing import Any, Dict, List

import duckdb

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)
logger = logging.getLogger(__name__)

RAW_DATA_DIR = Path("data/raw")
OUTPUT_REL_PATH = Path("docs/relationship_audit.json")

DATASETS = {
    "properties": "raw_comscore_properties.csv",
    "geography": "raw_comscore_geography.csv",
    "platforms": "raw_comscore_platforms.csv",
    "audience_monthly": "raw_comscore_audience_monthly.csv",
    "panel_sessions": "raw_comscore_panel_sessions.csv",
}


def register_views(con: duckdb.DuckDBPyConnection) -> Dict[str, List[str]]:
    """Registers all CSVs as DuckDB views and returns their column lists."""
    table_columns: Dict[str, List[str]] = {}
    for alias, filename in DATASETS.items():
        path = (RAW_DATA_DIR / filename).resolve()
        if not path.exists():
            raise FileNotFoundError(f"Missing dataset required for relationship discovery: {path}")
        file_str = str(path).replace("\\", "/")
        con.execute(f"CREATE OR REPLACE VIEW {alias} AS SELECT * FROM read_csv_auto('{file_str}', header=true);")
        cols = [row[0] for row in con.execute(f"DESCRIBE {alias};").fetchall()]
        table_columns[alias] = cols
    return table_columns


def check_referential_integrity(
    con: duckdb.DuckDBPyConnection,
    fact_table: str,
    dim_table: str,
    join_key: str,
) -> Dict[str, Any]:
    """Checks orphan foreign keys and cardinality between a fact and dimension table."""
    logger.info(f"Validating join: {fact_table}.{join_key} -> {dim_table}.{join_key}")

    orphan_query = f"""
        SELECT COUNT(DISTINCT f."{join_key}")
        FROM {fact_table} f
        LEFT JOIN {dim_table} d ON f."{join_key}" = d."{join_key}"
        WHERE f."{join_key}" IS NOT NULL AND d."{join_key}" IS NULL;
    """
    orphan_distinct_keys = con.execute(orphan_query).fetchone()[0]

    dim_dups_query = f"""
        SELECT COUNT(*) - COUNT(DISTINCT "{join_key}")
        FROM {dim_table}
        WHERE "{join_key}" IS NOT NULL;
    """
    dim_duplicate_keys = con.execute(dim_dups_query).fetchone()[0]

    return {
        "fact_table": fact_table,
        "dimension_table": dim_table,
        "join_key": join_key,
        "orphan_foreign_keys_in_fact": orphan_distinct_keys,
        "duplicate_keys_in_dimension": dim_duplicate_keys,
        "safe_for_inner_join": (orphan_distinct_keys == 0 and dim_duplicate_keys == 0),
    }


def run_relationship_discovery() -> None:
    con = duckdb.connect(database=":memory:")
    table_cols = register_views(con)

    facts = ["audience_monthly", "panel_sessions"]
    dimensions = ["properties", "geography", "platforms"]

    discovered_joins = []

    for fact in facts:
        for dim in dimensions:
            shared_keys = set(table_cols[fact]).intersection(set(table_cols[dim]))
            for key in sorted(shared_keys):
                if "id" in key.lower() or "code" in key.lower() or "key" in key.lower():
                    audit = check_referential_integrity(con, fact, dim, key)
                    discovered_joins.append(audit)

    output = {
        "table_schemas": table_cols,
        "join_integrity_checks": discovered_joins,
    }

    OUTPUT_REL_PATH.parent.mkdir(parents=True, exist_ok=True)
    with open(OUTPUT_REL_PATH, "w", encoding="utf-8") as f:
        json.dump(output, f, indent=2)

    logger.info(f"Relationship discovery complete. Saved to {OUTPUT_REL_PATH}")


if __name__ == "__main__":
    run_relationship_discovery()
