# ==========================================
# SECTION 1: IMPORTS & FASTAPI APP SETUP
# ==========================================
# Import os for checking optional DATABASE_URL persistence
import os
# Import time for tracking request latency
import time
# Import uuid for generating incident IDs for each analyzed request
import uuid
# Import Any for in-memory incident state tracking
from typing import Any

# Import FastAPI and HTTPException for REST endpoints
from fastapi import FastAPI, HTTPException
# Import BaseModel and Field for remediation approval payload
from pydantic import BaseModel, Field

# Import settings, logger, graph runner, remediation executor, storage, and schemas
from dataops_ai.core.config import settings
from dataops_ai.core.logging import get_logger
from dataops_ai.graph.builder import run_initial_workflow
from dataops_ai.graph.remediation_planner import execute_approved_remediation
from dataops_ai.schemas.incident import IncidentCreateRequest
from dataops_ai.storage.postgres_store import PostgresOperationalStore

# Initialize module logger
logger = get_logger(__name__)

# Keep lightweight in-memory store of workflow runs for local API testing
INCIDENT_RUN_STORE: dict[str, dict[str, Any]] = {}

# Keep in-memory operational counters for Prometheus-style /metrics inspection
SERVICE_METRICS: dict[str, int] = {
    "incidents_analyzed_total": 0,
    "remediations_approved_total": 0,
    "remediations_rejected_total": 0,
}


# ==========================================
# SECTION 2: API REQUEST SCHEMAS
# ==========================================
# Define request body for human-in-the-loop remediation approval
class RemediationApprovalRequest(BaseModel):
    model_config = {"extra": "forbid"}

    approved: bool = Field(..., description="True to approve and execute in sandbox, False to reject")
    operator_id: str = Field(..., min_length=1, description="Identifier of the approving operator")
    notes: str | None = Field(default=None, description="Optional operator review note")


# ==========================================
# SECTION 3: OPTIONAL POSTGRES PERSISTENCE HELPER
# ==========================================
# Sync incident and audit event to PostgreSQL when DATABASE_URL is configured
def _sync_to_postgres_if_configured(
    incident_id: str,
    state: dict[str, Any],
    actor: str,
    event_type: str,
    details: dict[str, Any],
) -> None:
    if not os.getenv("DATABASE_URL"):
        return
    try:
        store = PostgresOperationalStore()
        store.initialize_schema()
        store.upsert_incident(
            {
                "incident_id": incident_id,
                "pipeline_id": state.get("pipeline_id", "unknown"),
                "dag_id": state.get("dag_id", "unknown"),
                "run_id": state.get("run_id", "unknown"),
                "task_id": state.get("task_id", "unknown"),
                "failure_type": state.get("failure_type", "unknown"),
                "severity": state.get("severity", "MEDIUM"),
                "status": state.get("final_status") or state.get("incident_status", "OPEN"),
                "summary": state.get("error_message", "Incident recorded"),
            }
        )
        store.record_audit_event(
            incident_id=incident_id,
            workflow_id=state.get("workflow_id"),
            actor=actor,
            event_type=event_type,
            details=details,
        )
    except Exception as exc:
        logger.warning(
            f"Skipping PostgreSQL sync for '{incident_id}': {exc}",
            extra={"event_type": "postgres_sync_skipped", "incident_id": incident_id},
        )


# ==========================================
# SECTION 4: APP FACTORY & ENDPOINTS
# ==========================================
# Build and configure FastAPI application instance
def create_app() -> FastAPI:
    application = FastAPI(
        title="DataOps AI Reliability & Governance API",
        version="0.5.0",
    )

    # Return service health and active configuration metadata
    @application.get("/health")
    def health_check() -> dict[str, str]:
        return {
            "status": "ok",
            "service": settings.app.name,
            "llm_provider": settings.llm.default_provider,
        }

    # Return operational counters and active incident store size
    @application.get("/metrics")
    def metrics_endpoint() -> dict[str, Any]:
        return {
            "service": settings.app.name,
            "active_incidents_in_memory": len(INCIDENT_RUN_STORE),
            **SERVICE_METRICS,
        }

    # List analyzed incidents currently tracked in memory
    @application.get("/api/v1/incidents")
    def list_incidents() -> list[dict[str, Any]]:
        return [
            {
                "incident_id": inc_id,
                "pipeline_id": item.get("pipeline_id"),
                "dag_id": item.get("dag_id"),
                "failure_type": item.get("failure_type"),
                "final_status": item.get("final_status"),
                "approval_status": item.get("approval_status"),
            }
            for inc_id, item in INCIDENT_RUN_STORE.items()
        ]

    # Trigger investigation, lineage trace, RCA, Critic review, and remediation plan
    @application.post("/api/v1/incidents/analyze")
    def analyze_incident(request: IncidentCreateRequest) -> dict[str, Any]:
        start_ts = time.perf_counter()
        incident_id = f"INC-{uuid.uuid4().hex[:8].upper()}"
        payload = {
            **request.model_dump(mode="json"),
            "incident_id": incident_id,
        }
        result = run_initial_workflow(payload)
        elapsed_ms = round((time.perf_counter() - start_ts) * 1000, 2)
        result["latency_ms"] = elapsed_ms

        INCIDENT_RUN_STORE[incident_id] = result
        SERVICE_METRICS["incidents_analyzed_total"] += 1

        _sync_to_postgres_if_configured(
            incident_id=incident_id,
            state=result,
            actor="langgraph_orchestrator",
            event_type="incident_analyzed",
            details={"final_status": result.get("final_status"), "latency_ms": elapsed_ms},
        )
        return result

    # Approve or reject a pending remediation plan for an analyzed incident
    @application.post("/api/v1/incidents/{incident_id}/remediate/approve")
    def approve_remediation(incident_id: str, decision: RemediationApprovalRequest) -> dict[str, Any]:
        state = INCIDENT_RUN_STORE.get(incident_id)
        if not state:
            raise HTTPException(status_code=404, detail=f"Incident '{incident_id}' not found")

        plan = state.get("remediation_plan")
        if not plan:
            raise HTTPException(status_code=400, detail="No remediation plan available for this incident")

        if not decision.approved:
            updated = {
                **state,
                "approval_status": "REJECTED",
                "workflow_status": "COMPLETED",
                "final_status": "REMEDIATION_REJECTED",
                "remediation_result": {
                    "status": "REJECTED_BY_OPERATOR",
                    "operator_id": decision.operator_id,
                    "notes": decision.notes,
                },
            }
            INCIDENT_RUN_STORE[incident_id] = updated
            SERVICE_METRICS["remediations_rejected_total"] += 1
            _sync_to_postgres_if_configured(
                incident_id=incident_id,
                state=updated,
                actor=decision.operator_id,
                event_type="remediation_rejected",
                details={"notes": decision.notes},
            )
            return updated

        exec_updates = execute_approved_remediation(state, plan)
        updated = {
            **state,
            **exec_updates,
            "approved_by_operator": True,
        }
        INCIDENT_RUN_STORE[incident_id] = updated
        SERVICE_METRICS["remediations_approved_total"] += 1
        _sync_to_postgres_if_configured(
            incident_id=incident_id,
            state=updated,
            actor=decision.operator_id,
            event_type="remediation_approved",
            details={"remediation_result": updated.get("remediation_result")},
        )
        return updated

    return application


# Module-level FastAPI app instance used by uvicorn and tests
app = create_app()