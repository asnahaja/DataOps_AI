# ==========================================
# SECTION 1: IMPORTS & TYPING SETUP
# ==========================================
# Import duckdb for deterministic SQL rule evaluation
import duckdb

# Import EvidenceItem schema and DuckDBSandbox
from dataops_ai.schemas.incident import EvidenceItem
from dataops_ai.storage.duckdb_sandbox import DuckDBSandbox


# ==========================================
# SECTION 2: DETERMINISTIC DATA QUALITY RULES
# ==========================================
# Evaluate schema, null-rate, and primary-key uniqueness checks in DuckDB
class DeterministicQualityValidator:
    # Bind validator to a DuckDBSandbox instance
    def __init__(self, sandbox: DuckDBSandbox | None = None) -> None:
        # Use provided sandbox or default D drive sandbox
        self.sandbox = sandbox or DuckDBSandbox()

    # Run deterministic checks against a loaded sandbox table and return EvidenceItem
    def validate_table(
        self,
        incident_id: str,
        table_name: str,
        expected_columns: list[str],
        primary_key: str = "order_id",
        max_null_ratio: float = 0.05,
    ) -> EvidenceItem:
        # Validate identifiers strictly before running SQL
        if not table_name.isidentifier() or not primary_key.isidentifier():
            raise ValueError("Invalid table or primary_key identifier")

        # Profile table schema, row count, and null counts
        profile = self.sandbox.profile_table(table_name)
        actual_cols = [col["name"] for col in profile["columns"]]
        row_count = profile["row_count"]

        # Detect missing or unexpected columns
        missing_cols = [c for c in expected_columns if c not in actual_cols]
        extra_cols = [c for c in actual_cols if c not in expected_columns]

        # Detect duplicate primary keys deterministically
        with duckdb.connect(str(self.sandbox.db_path)) as conn:
            distinct_pk = int(
                conn.execute(f'SELECT COUNT(DISTINCT "{primary_key}") FROM {table_name}').fetchone()[0]
            )
        duplicate_rows = max(0, row_count - distinct_pk)

        # Detect columns exceeding allowed null ratio
        high_null_columns: dict[str, float] = {}
        if row_count > 0:
            for col_name, null_cnt in profile["null_counts"].items():
                ratio = round(null_cnt / row_count, 4)
                if ratio > max_null_ratio:
                    high_null_columns[col_name] = ratio

        # Summarize overall pass/fail status
        passed = not missing_cols and not extra_cols and duplicate_rows == 0 and not high_null_columns

        # Return traceable EvidenceItem for RCA and remediation agents
        return EvidenceItem(
            evidence_id=f"EV-{incident_id}-DQ01",
            incident_id=incident_id,
            source_type="quality",
            source_reference=f"duckdb://{self.sandbox.db_path}/{table_name}",
            evidence_type="deterministic_quality_check",
            structured_payload={
                "passed": passed,
                "row_count": row_count,
                "missing_columns": missing_cols,
                "extra_columns": extra_cols,
                "duplicate_rows": duplicate_rows,
                "high_null_columns": high_null_columns,
            },
        )