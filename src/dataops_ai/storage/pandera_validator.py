# ==========================================
# SECTION 1: IMPORTS & VALIDATION CONTRACT
# ==========================================
from typing import Any

import duckdb
import pandera.pandas as pa
from pandera.errors import SchemaError, SchemaErrors

from dataops_ai.storage.duckdb_sandbox import DuckDBSandbox


# Known column types for the current orders data contract.
# Unknown expected columns are still checked for presence,
# while their types remain caller-defined.
ORDERS_COLUMN_TYPES: dict[str, Any] = {
    "order_id": pa.String,
    "customer_id": pa.String,
    "amount": pa.Float64,
    "currency": pa.String,
    "order_date": pa.DateTime,
}


# ==========================================
# SECTION 2: PANDERA DATAFRAME VALIDATOR
# ==========================================
class PanderaQualityValidator:

    def __init__(self, sandbox: DuckDBSandbox) -> None:
        self.sandbox = sandbox

    def build_schema(
        self,
        expected_columns: list[str],
        primary_key: str,
    ) -> pa.DataFrameSchema:

        if not expected_columns:
            raise ValueError("expected_columns cannot be empty.")

        if len(expected_columns) != len(set(expected_columns)):
            raise ValueError("expected_columns cannot contain duplicates.")

        if primary_key not in expected_columns:
            raise ValueError(
                f"Primary key '{primary_key}' must be included "
                "in expected_columns."
            )

        columns: dict[str, pa.Column] = {}

        for column_name in expected_columns:
            dtype = ORDERS_COLUMN_TYPES.get(column_name)

            columns[column_name] = pa.Column(
                dtype=dtype,
                nullable=column_name != primary_key,
                unique=column_name == primary_key,
                required=True,
            )

        return pa.DataFrameSchema(
            columns=columns,
            strict=True,
            coerce=False,
        )

    def validate_table(
        self,
        table_name: str,
        expected_columns: list[str],
        primary_key: str,
    ) -> dict[str, Any]:

        if not table_name.isidentifier():
            raise ValueError(f"Invalid table identifier: {table_name}")

        schema = self.build_schema(
            expected_columns=expected_columns,
            primary_key=primary_key,
        )

        # Read the existing DuckDB sandbox table into a DataFrame.
        with duckdb.connect(str(self.sandbox.db_path)) as conn:
            dataframe = conn.execute(
                f"SELECT * FROM {table_name}"
            ).fetchdf()

        try:
            schema.validate(dataframe, lazy=True)

            return {
                "passed": True,
                "schema_name": "orders_data_contract",
                "error_count": 0,
                "failure_cases": [],
                "failure_cases_truncated": False,
            }

        except (SchemaError, SchemaErrors) as exc:
            failure_cases_df = getattr(exc, "failure_cases", None)

            if failure_cases_df is not None:
                error_count = int(len(failure_cases_df))
                failure_cases = (
                    failure_cases_df.head(20).to_dict(orient="records")
                )

                # Convert Pandas/Numpy values into JSON-safe primitives.
                import json

                failure_cases = json.loads(
                    failure_cases_df.head(20).to_json(
                        orient="records",
                        date_format="iso",
                    )
                )
            else:
                error_count = 1
                failure_cases = [{"error": str(exc)[:500]}]

            return {
                "passed": False,
                "schema_name": "orders_data_contract",
                "error_count": error_count,
                "failure_cases": failure_cases,
                "failure_cases_truncated": error_count > 20,
            }