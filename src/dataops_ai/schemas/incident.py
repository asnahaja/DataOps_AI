# ==========================================
# SECTION 1: IMPORTS & TYPING SETUP
# ==========================================
# Import datetime and timezone for UTC timestamps
from datetime import datetime, timezone
# Import Literal for fixed enum-like status and severity sets
from typing import Any, Literal

# Import BaseModel, ConfigDict, and Field for Pydantic validation
from pydantic import BaseModel, ConfigDict, Field


# ==========================================
# SECTION 2: INCIDENT INPUT & RECORD SCHEMAS
# ==========================================
# Define validated payload for creating or receiving a pipeline incident
class IncidentCreateRequest(BaseModel):
    # Reject unexpected extra fields to keep payloads strict
    model_config = ConfigDict(extra="forbid")

    # Identifier of the logical data pipeline
    pipeline_id: str = Field(..., min_length=1, max_length=120)
    # Airflow DAG identifier associated with the failure
    dag_id: str = Field(..., min_length=1, max_length=120)
    # Specific DAG run identifier
    run_id: str = Field(..., min_length=1, max_length=160)
    # Task identifier where execution or validation failed
    task_id: str = Field(..., min_length=1, max_length=160)
    # Categorized failure mode (e.g., schema_drift, missing_data, pipeline_error)
    failure_type: str = Field(..., min_length=1, max_length=80)
    # Severity classification for incident prioritization
    severity: Literal["LOW", "MEDIUM", "HIGH", "CRITICAL"] = "MEDIUM"
    # Human-readable failure message or error summary
    error_message: str = Field(..., min_length=1, max_length=4000)
    # Optional structured metadata from Airflow or quality checks
    metadata: dict[str, Any] = Field(default_factory=dict)
    # Optional idempotency key to prevent duplicate incident creation
    idempotency_key: str | None = Field(default=None, max_length=200)


# Define persisted incident representation with lifecycle status
class IncidentRecord(BaseModel):
    # Unique incident identifier
    incident_id: str
    # Pipeline identifier
    pipeline_id: str
    # Airflow DAG identifier
    dag_id: str
    # DAG run identifier
    run_id: str
    # Failed task identifier
    task_id: str
    # Failure category
    failure_type: str
    # Incident severity level
    severity: Literal["LOW", "MEDIUM", "HIGH", "CRITICAL"]
    # Current incident lifecycle status
    status: Literal[
        "OPEN",
        "INVESTIGATING",
        "AWAITING_APPROVAL",
        "REMEDIATING",
        "VERIFYING",
        "RESOLVED",
        "FAILED",
        "REJECTED",
    ] = "OPEN"
    # Short incident summary text
    summary: str
    # UTC creation timestamp
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    # UTC last-updated timestamp
    updated_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


# ==========================================
# SECTION 3: EVIDENCE & RCA SCHEMAS
# ==========================================
# Define a single collected evidence record with source traceability
class EvidenceItem(BaseModel):
    # Unique evidence identifier cited by RCA and remediation steps
    evidence_id: str
    # Parent incident identifier
    incident_id: str
    # Investigation source domain (pipeline, quality, lineage, observability)
    source_type: Literal["pipeline", "quality", "lineage", "observability", "runbook"]
    # Reference to log file, metric query, table, or DAG run
    source_reference: str
    # Specific evidence category (e.g., task_log, schema_diff, dependency_path)
    evidence_type: str
    # Structured evidence details payload
    structured_payload: dict[str, Any] = Field(default_factory=dict)
    # UTC timestamp when evidence was collected
    collected_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


# Define structured Root Cause Analysis output schema
class RCAReport(BaseModel):
    # Primary diagnosed root cause statement
    primary_cause: str = Field(..., min_length=1)
    # Alternative hypotheses considered during analysis
    alternative_hypotheses: list[str] = Field(default_factory=list)
    # Confidence score bounded between 0.0 and 1.0
    confidence: float = Field(..., ge=0.0, le=1.0)
    # Evidence IDs supporting the primary root cause
    supporting_evidence_ids: list[str] = Field(default_factory=list)
    # Evidence IDs contradicting or weakening hypotheses
    contradicting_evidence_ids: list[str] = Field(default_factory=list)
    # Concise explanation tying evidence to the root cause
    explanation: str = Field(..., min_length=1)
    # Follow-up investigation steps when evidence is incomplete
    recommended_next_steps: list[str] = Field(default_factory=list)