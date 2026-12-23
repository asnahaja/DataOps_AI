
# ==========================================
# SECTION 1: IMPORTS & TYPING SETUP
# ==========================================

from datetime import datetime, timezone
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field


# ==========================================
# SECTION 2: INCIDENT INPUT & RECORD SCHEMAS
# ==========================================

class IncidentCreateRequest(BaseModel):

    # Reject unexpected extra fields
    model_config = ConfigDict(extra="forbid")

    pipeline_id: str = Field(..., min_length=1, max_length=120)

    dag_id: str = Field(..., min_length=1, max_length=120)

    run_id: str = Field(..., min_length=1, max_length=160)

    task_id: str = Field(..., min_length=1, max_length=160)

    failure_type: str = Field(..., min_length=1, max_length=80)

    severity: Literal[
        "LOW",
        "MEDIUM",
        "HIGH",
        "CRITICAL",
    ] = "MEDIUM"

    error_message: str = Field(..., min_length=1, max_length=4000)

    metadata: dict[str, Any] = Field(default_factory=dict)

    idempotency_key: str | None = Field(
        default=None,
        max_length=200,
    )


class IncidentRecord(BaseModel):

    incident_id: str

    pipeline_id: str

    dag_id: str

    run_id: str

    task_id: str

    failure_type: str

    severity: Literal[
        "LOW",
        "MEDIUM",
        "HIGH",
        "CRITICAL",
    ]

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

    summary: str

    created_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc)
    )

    updated_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc)
    )


# ==========================================
# SECTION 3: EVIDENCE & RCA SCHEMAS
# ==========================================

class EvidenceItem(BaseModel):

    evidence_id: str

    incident_id: str

    source_type: Literal[
        "pipeline",
        "airflow",
        "quality",
        "lineage",
        "observability",
        "runbook",
    ]

    source_reference: str

    evidence_type: str

    structured_payload: dict[str, Any] = Field(
        default_factory=dict
    )

    collected_at: datetime = Field(
        default_factory=lambda: datetime.now(timezone.utc)
    )


class RCAReport(BaseModel):

    # Primary diagnosed root cause
    primary_cause: str = Field(
        ...,
        min_length=1,
        description=(
            "The most likely root cause supported by available evidence."
        ),
    )

    # Alternative explanations
    alternative_hypotheses: list[str] = Field(
        default_factory=list,
        description=(
            "Other plausible explanations not yet ruled out."
        ),
    )

    # Confidence score between 0 and 1, not a percentage
    confidence: float = Field(
        ...,
        ge=0.0,
        le=1.0,
        description=(
            "A decimal confidence score between 0.0 and 1.0 inclusive. "
            "For example, 0.95 represents 95 percent confidence. "
            "Never return 95 for 95 percent."
        ),
    )

    # Evidence supporting the diagnosis
    supporting_evidence_ids: list[str] = Field(
        default_factory=list,
        description=(
            "Only evidence IDs that directly support the primary cause."
        ),
    )

    # Evidence contradicting the diagnosis
    contradicting_evidence_ids: list[str] = Field(
        default_factory=list,
        description=(
            "Evidence IDs that contradict or weaken the primary cause."
        ),
    )

    # Explanation of the diagnosis
    explanation: str = Field(
        ...,
        min_length=1,
        description=(
            "Explain how the available evidence supports the diagnosis."
        ),
    )

    # Follow-up investigation actions
    recommended_next_steps: list[str] = Field(
        default_factory=list,
        description=(
            "Concrete steps to investigate or validate the diagnosis."
        ),
    )
