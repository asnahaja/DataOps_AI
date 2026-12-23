# ==========================================
# SECTION 1: IMPORTS & TYPING SETUP
# ==========================================
import duckdb

from dataops_ai.schemas.incident import EvidenceItem
from dataops_ai.storage.duckdb_sandbox import DuckDBSandbox
from dataops_ai.storage.pandera_validator import PanderaQualityValidator


# ==========================================
# SECTION 2: COMBINED DATA QUALITY VALIDATOR
# ==========================================
class DeterministicQualityValidator:

    def __init__(self, sandbox: DuckDBSandbox | None = None) -> None:
        self.sandbox = sandbox or DuckDBSandbox()
        self.pandera_validator = PanderaQualityValidator(self.sandbox)

    def validate_table(
        self,
        incident_id: str,
        table_name: str,
        expected_columns: list[str],
        primary_key: str = "order_id",
        max_null_ratio: float = 0.05,
    ) -> EvidenceItem:

        # Validate identifiers strictly before running SQL.
        if not table_name.isidentifier() or not primary_key.isidentifier():
            raise ValueError("Invalid table or primary_key identifier")

        if not 0 <= max_null_ratio <= 1:
            raise ValueError("max_null_ratio must be between 0 and 1.")

        # ------------------------------------------
        # A. Existing DuckDB deterministic checks
        # ------------------------------------------
        profile = self.sandbox.profile_table(table_name)
        actual_cols = [col["name"] for col in profile["columns"]]
        row_count = profile["row_count"]

        missing_cols = [
            column for column in expected_columns
            if column not in actual_cols
        ]

        extra_cols = [
            column for column in actual_cols
            if column not in expected_columns
        ]

        with duckdb.connect(str(self.sandbox.db_path)) as conn:
            distinct_pk = int(
                conn.execute(
                    f'SELECT COUNT(DISTINCT "{primary_key}") '
                    f'FROM {table_name}'
                ).fetchone()[0]
            )

        duplicate_rows = max(0, row_count - distinct_pk)

        high_null_columns: dict[str, float] = {}

        if row_count > 0:
            for col_name, null_count in profile["null_counts"].items():
                ratio = round(null_count / row_count, 4)

                if ratio > max_null_ratio:
                    high_null_columns[col_name] = ratio

        duckdb_passed = (
            not missing_cols
            and not extra_cols
            and duplicate_rows == 0
            and not high_null_columns
        )

        # ------------------------------------------
        # B. Additional Pandera schema/type checks
        # ------------------------------------------
        pandera_result = self.pandera_validator.validate_table(
            table_name=table_name,
            expected_columns=expected_columns,
            primary_key=primary_key,
        )

        # ------------------------------------------
        # C. Combined quality outcome
        # ------------------------------------------
        passed = duckdb_passed and pandera_result["passed"]

        # Return one traceable evidence record for the graph.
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
                "duckdb_passed": duckdb_passed,
                "pandera": pandera_result,
            },
        )