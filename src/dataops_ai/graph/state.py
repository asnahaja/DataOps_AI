# ==========================================
# SECTION 1: IMPORTS & TYPING SETUP
# ==========================================
# Import Annotated and operator for reducer-based list merging
import operator
from typing import Annotated, Any, TypedDict


# ==========================================
# SECTION 2: SHARED LANGGRAPH STATE MODEL
# ==========================================
# Define typed state shared across nodes in the graph
class IncidentGraphState(TypedDict, total=False):
    # Unique identifier for the incident being investigated
    incident_id: str
    # Unique identifier for the workflow run
    workflow_id: str
    # Logical data pipeline identifier
    pipeline_id: str
    # Airflow DAG identifier
    dag_id: str
    # Airflow DAG run identifier
    run_id: str
    # Failed task identifier
    task_id: str
    # Categorized failure mode string
    failure_type: str
    # Incident severity classification
    severity: str
    # Initial error message or failure summary
    error_message: str
    # Original Airflow task execution metadata
    metadata: dict[str, Any]
    # Original Airflow event timestamp
    occurred_at: str | None
    # Optional CSV/data file path for deterministic DuckDB sandbox checks
    dataset_path: str | None
    # Optional target table name inside DuckDBSandbox
    sandbox_table_name: str | None
    # Recorded human approval decision and operator details
    approval_record: dict[str, Any] | None
    # Timestamp when the approval decision was recorded
    approved_at: str | None
    # Current incident lifecycle status
    incident_status: str
    # Current workflow execution status
    workflow_status: str
    # Name of the latest active or completed graph node
    current_node: str
    # Ordered list of investigation tasks planned
    investigation_plan: list[str]
    # Collected evidence items appended across nodes
    evidence_registry: Annotated[list[dict[str, Any]], operator.add]
    # Structured RCA output serialized from RCAReport
    root_cause: dict[str, Any] | None
    # Confidence score associated with the diagnosis
    root_cause_confidence: float | None
    # Number of critic-triggered investigation loops executed
    investigation_loops: int
    # Whether the critic approved the synthesized RCA
    critic_approved: bool
    # Actionable critic feedback or escalation reason
    critic_feedback: str | None
    # Proposed remediation plan dictionary
    remediation_plan: dict[str, Any] | None
    # Approval gate status (PENDING_APPROVAL, APPROVED, etc.)
    approval_status: str | None
    # Execution output from sandbox remediation template
    remediation_result: dict[str, Any] | None
    # Final status once the graph completes
    final_status: str | None
    # Recorded errors or warnings encountered during execution
    error_history: Annotated[list[str], operator.add]
    # NetworkX lineage impact analysis for the current incident
    lineage_impact: dict[str, Any]
    # Downstream assets potentially affected by the failed DAG
    affected_assets: list[str]
    thread_id: str
    plan_id: str
    plan_hash: str