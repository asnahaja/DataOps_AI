# ==========================================
# SECTION 1: IMPORTS & DEFAULT CONTRACTS
# ==========================================
# Import Path for resolving local sample or sandbox file paths
from pathlib import Path
# Import Any for graph node return dictionaries
from typing import Any

# Import logger from core package
from dataops_ai.core.logging import get_logger
# Import graph state contract
from dataops_ai.graph.state import IncidentGraphState
# Import DuckDB sandbox and deterministic quality validator
from dataops_ai.storage.duckdb_sandbox import DuckDBSandbox
from dataops_ai.storage.quality_validator import DeterministicQualityValidator

# Initialize module logger for quality investigation nodes
logger = get_logger(__name__)

# Define baseline expected schema for the sample orders table
DEFAULT_EXPECTED_ORDERS_COLUMNS: list[str] = [
    "order_id",
    "customer_id",
    "amount",
    "currency",
    "order_date",
]


# ==========================================
# SECTION 2: SANDBOX QUALITY GRAPH NODE
# ==========================================
# Load dataset into DuckDBSandbox and run deterministic quality checks
def run_sandbox_quality_check_node(
    state: IncidentGraphState,
    dataset_path: str | Path,
    table_name: str = "orders_incident_check",
    expected_columns: list[str] | None = None,
    primary_key: str = "order_id",
    max_null_ratio: float = 0.05,
) -> dict[str, Any]:
    # Resolve incident identifier for evidence and logging
    incident_id = state.get("incident_id", "INC-UNKNOWN")
    # Resolve expected column contract
    cols = expected_columns or DEFAULT_EXPECTED_ORDERS_COLUMNS

    # Materialize dataset in local DuckDB sandbox and validate deterministically
    sandbox = DuckDBSandbox()
    sandbox.load_file_to_table(dataset_path, table_name)
    validator = DeterministicQualityValidator(sandbox)
    evidence = validator.validate_table(
        incident_id=incident_id,
        table_name=table_name,
        expected_columns=cols,
        primary_key=primary_key,
        max_null_ratio=max_null_ratio,
    )

    # Log quality evaluation outcome
    logger.info(
        f"Completed DuckDB quality check for table '{table_name}' (passed={evidence.structured_payload.get('passed')})",
        extra={
            "event_type": "sandbox_quality_check",
            "incident_id": incident_id,
            "workflow_id": state.get("workflow_id"),
            "node_name": "sandbox_quality_check",
        },
    )

    # Append serialized quality EvidenceItem to graph state
    return {
        "evidence_registry": [evidence.model_dump(mode="json")],
        "current_node": "sandbox_quality_check",
    }