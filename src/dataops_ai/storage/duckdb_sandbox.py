# ==========================================
# SECTION 1: IMPORTS & TYPING SETUP
# ==========================================
# Import Path for managing local DuckDB files on D drive
from pathlib import Path
# Import Any for structured query and validation results
from typing import Any

# Import duckdb for embedded local analytical SQL execution
import duckdb

# Import settings and logger from core package
from dataops_ai.core.config import settings
from dataops_ai.core.logging import get_logger

# Initialize module logger for DuckDB sandbox operations
logger = get_logger(__name__)


# ==========================================
# SECTION 2: DETERMINISTIC DUCKDB SANDBOX
# ==========================================
# Provide an isolated local DuckDB database for validation and remediation dry-runs
class DuckDBSandbox:
    # Initialize sandbox file path inside D:\Projects\DataOps-AI\data\sandbox
    def __init__(self, db_path: str | Path | None = None) -> None:
        # Resolve default sandbox database path under workspace root
        default_dir = Path(settings.app.workspace_root) / "data" / "sandbox"
        default_dir.mkdir(parents=True, exist_ok=True)
        self.db_path = Path(db_path) if db_path else default_dir / "sandbox.duckdb"

    # Load a local CSV or Parquet file into a sandbox table safely
    def load_file_to_table(self, file_path: str | Path, table_name: str) -> dict[str, Any]:
        # Validate table identifier to prevent unsafe SQL injection
        if not table_name.isidentifier():
            raise ValueError(f"Invalid table identifier: {table_name}")

        # Resolve source file path and verify it exists
        source = Path(file_path)
        if not source.exists():
            raise FileNotFoundError(f"Source dataset not found: {source}")

        # Open short-lived DuckDB connection and materialize sandbox table
        with duckdb.connect(str(self.db_path)) as conn:
            conn.execute(
                f"CREATE OR REPLACE TABLE {table_name} AS SELECT * FROM read_csv_auto(?)",
                [str(source)],
            )
            row_count = conn.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0]

        # Log table load summary
        logger.info(
            f"Loaded {row_count} rows into sandbox table '{table_name}'",
            extra={"event_type": "sandbox_load"},
        )
        return {"table_name": table_name, "row_count": int(row_count), "db_path": str(self.db_path)}

    # Inspect column names, data types, row count, and null counts for a sandbox table
    def profile_table(self, table_name: str) -> dict[str, Any]:
        # Validate table identifier before querying catalog
        if not table_name.isidentifier():
            raise ValueError(f"Invalid table identifier: {table_name}")

        with duckdb.connect(str(self.db_path)) as conn:
            # Fetch column schema metadata via DESCRIBE
            schema_rows = conn.execute(f"DESCRIBE {table_name}").fetchall()
            columns = [{"name": row[0], "type": row[1], "null": row[2]} for row in schema_rows]
            # Compute total rows in table
            row_count = int(conn.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0])
            # Compute per-column null counts deterministically
            null_counts: dict[str, int] = {}
            for col in columns:
                col_name = col["name"]
                nulls = conn.execute(
                    f'SELECT COUNT(*) FROM {table_name} WHERE "{col_name}" IS NULL'
                ).fetchone()[0]
                null_counts[col_name] = int(nulls)

        return {
            "table_name": table_name,
            "row_count": row_count,
            "columns": columns,
            "null_counts": null_counts,
        }

    # Execute a pre-approved, parameterized remediation template on a sandbox copy
    def run_approved_remediation_template(
        self,
        template_name: str,
        table_name: str,
        params: dict[str, Any],
    ) -> dict[str, Any]:
        # Validate table identifier strictly
        if not table_name.isidentifier():
            raise ValueError(f"Invalid table identifier: {table_name}")

        # Support only explicit, pre-approved deterministic templates (no free-form LLM SQL)
        with duckdb.connect(str(self.db_path)) as conn:
            before_count = int(conn.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0])

            if template_name == "deduplicate_by_key":
                key_col = str(params.get("key_column", ""))
                if not key_col.isidentifier():
                    raise ValueError(f"Invalid key_column identifier: {key_col}")
                conn.execute(
                    f"""
                    CREATE OR REPLACE TABLE {table_name} AS
                    SELECT DISTINCT ON ("{key_col}") * FROM {table_name}
                    """
                )
            elif template_name == "fill_numeric_null_with_zero":
                target_col = str(params.get("target_column", ""))
                if not target_col.isidentifier():
                    raise ValueError(f"Invalid target_column identifier: {target_col}")
                conn.execute(
                    f'UPDATE {table_name} SET "{target_col}" = 0 WHERE "{target_col}" IS NULL'
                )
            else:
                raise ValueError(f"Unsupported remediation template: {template_name}")

            after_count = int(conn.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0])

        return {
            "template_name": template_name,
            "table_name": table_name,
            "before_row_count": before_count,
            "after_row_count": after_count,
            "status": "SANDBOX_APPLIED",
        }