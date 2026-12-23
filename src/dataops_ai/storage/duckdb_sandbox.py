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
        # Validate the target table identifier before using it in SQL
        if not table_name.isidentifier():
            raise ValueError(f"Invalid table name: {table_name}")

        if not isinstance(params, dict):
            raise ValueError("Remediation parameters must be a dictionary.")

        if template_name not in {
            "deduplicate_by_key",
            "fill_numeric_null_with_zero",
        }:
            raise ValueError(f"Unsupported remediation template: {template_name}")

        with duckdb.connect(str(self.db_path)) as conn:
            conn.execute("BEGIN TRANSACTION")

            try:
                # Confirm the target table exists in the sandbox
                table_exists = conn.execute(
                    """
                    SELECT COUNT(*)
                    FROM information_schema.tables
                    WHERE table_schema = 'main'
                      AND table_name = ?
                    """,
                    [table_name],
                ).fetchone()[0]

                if not table_exists:
                    raise ValueError(
                        f"Sandbox table '{table_name}' does not exist."
                    )

                # Read the actual table schema
                schema_rows = conn.execute(
                    f"DESCRIBE {table_name}"
                ).fetchall()

                column_types = {
                    row[0]: str(row[1]).upper()
                    for row in schema_rows
                }

                before_count = int(
                    conn.execute(
                        f"SELECT COUNT(*) FROM {table_name}"
                    ).fetchone()[0]
                )

                if template_name == "deduplicate_by_key":
                    key_col = params.get("key_column")

                    if not isinstance(key_col, str) or key_col not in column_types:
                        raise ValueError(
                            f"Deduplication key column '{key_col}' "
                            f"does not exist in '{table_name}'."
                        )

                    # Keep the first physical row for each key.
                    # rowid provides a deterministic ordering within this table.
                    conn.execute(
                        f"""
                        CREATE OR REPLACE TABLE {table_name} AS
                        SELECT *
                        FROM {table_name}
                        QUALIFY ROW_NUMBER() OVER (
                            PARTITION BY "{key_col}"
                            ORDER BY rowid
                        ) = 1
                        """
                    )

                elif template_name == "fill_numeric_null_with_zero":
                    target_col = params.get("target_column")

                    if not isinstance(target_col, str) or target_col not in column_types:
                        raise ValueError(
                            f"Target column '{target_col}' "
                            f"does not exist in '{table_name}'."
                        )

                    # Only allow numeric column types.
                    numeric_prefixes = (
                        "TINYINT",
                        "SMALLINT",
                        "INTEGER",
                        "BIGINT",
                        "HUGEINT",
                        "UTINYINT",
                        "USMALLINT",
                        "UINTEGER",
                        "UBIGINT",
                        "UHUGEINT",
                        "DECIMAL",
                        "NUMERIC",
                        "FLOAT",
                        "DOUBLE",
                        "REAL",
                    )

                    column_type = column_types[target_col]

                    if not column_type.startswith(numeric_prefixes):
                        raise ValueError(
                            f"Cannot fill '{target_col}' with zero: "
                            f"column type '{column_type}' is not numeric."
                        )

                    nulls_before = int(
                        conn.execute(
                            f"""
                            SELECT COUNT(*)
                            FROM {table_name}
                            WHERE "{target_col}" IS NULL
                            """
                        ).fetchone()[0]
                    )

                    conn.execute(
                        f"""
                        UPDATE {table_name}
                        SET "{target_col}" = 0
                        WHERE "{target_col}" IS NULL
                        """
                    )

                    nulls_after = int(
                        conn.execute(
                            f"""
                            SELECT COUNT(*)
                            FROM {table_name}
                            WHERE "{target_col}" IS NULL
                            """
                        ).fetchone()[0]
                    )

                    if nulls_after != 0:
                        raise RuntimeError(
                            f"Verification failed: {nulls_after} null values remain."
                        )

                after_count = int(
                    conn.execute(
                        f"SELECT COUNT(*) FROM {table_name}"
                    ).fetchone()[0]
                )

                conn.execute("COMMIT")

            except Exception:
                conn.execute("ROLLBACK")
                raise

        logger.info(
            f"Applied remediation template '{template_name}' to '{table_name}'",
            extra={
                "event_type": "sandbox_remediation",
                "template_name": template_name,
                "table_name": table_name,
            },
        )

        result = {
            "template_name": template_name,
            "table_name": table_name,
            "before_row_count": before_count,
            "after_row_count": after_count,
            "status": "SANDBOX_APPLIED",
        }

        if template_name == "fill_numeric_null_with_zero":
            result["nulls_filled"] = nulls_before
            result["nulls_remaining"] = nulls_after

        return result


    def verify_remediation(
        self,
        template_name: str,
        table_name: str,
        params: dict[str, Any],
    ) -> dict[str, Any]:
        if not table_name.isidentifier():
            raise ValueError(f"Invalid table name: {table_name}")

        if not isinstance(params, dict):
            raise ValueError("Verification parameters must be a dictionary.")

        with duckdb.connect(str(self.db_path)) as conn:
            table_exists = conn.execute(
                """
                SELECT COUNT(*)
                FROM information_schema.tables
                WHERE table_schema = 'main'
                  AND table_name = ?
                """,
                [table_name],
            ).fetchone()[0]

            if not table_exists:
                raise ValueError(
                    f"Cannot verify: sandbox table '{table_name}' does not exist."
                )

            schema_rows = conn.execute(
                f"DESCRIBE {table_name}"
            ).fetchall()

            columns = {row[0] for row in schema_rows}

            if template_name == "deduplicate_by_key":
                key_col = params.get("key_column")

                if not isinstance(key_col, str) or key_col not in columns:
                    raise ValueError(
                        f"Cannot verify: key column '{key_col}' does not exist."
                    )

                duplicate_groups = int(
                    conn.execute(
                        f"""
                        SELECT COUNT(*)
                        FROM (
                            SELECT "{key_col}"
                            FROM {table_name}
                            GROUP BY "{key_col}"
                            HAVING COUNT(*) > 1
                        ) AS duplicate_groups
                        """
                    ).fetchone()[0]
                )

                verified = duplicate_groups == 0

                return {
                    "verified": verified,
                    "check": "no_duplicate_keys",
                    "column": key_col,
                    "duplicate_groups_remaining": duplicate_groups,
                }

            if template_name == "fill_numeric_null_with_zero":
                target_col = params.get("target_column")

                if not isinstance(target_col, str) or target_col not in columns:
                    raise ValueError(
                        f"Cannot verify: target column '{target_col}' does not exist."
                    )

                null_count = int(
                    conn.execute(
                        f"""
                        SELECT COUNT(*)
                        FROM {table_name}
                        WHERE "{target_col}" IS NULL
                        """
                    ).fetchone()[0]
                )

                return {
                    "verified": null_count == 0,
                    "check": "target_column_has_no_nulls",
                    "column": target_col,
                    "nulls_remaining": null_count,
                }

            raise ValueError(
                f"Unsupported verification template: {template_name}"
            )
