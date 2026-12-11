# ==========================================
# SECTION 1: IMPORTS & FASTAPI APP SETUP
# ==========================================
# Import uuid for generating incident IDs when omitted
import uuid
# Import Any for in-memory incident state tracking
from typing import Any

# Import FastAPI and HTTPException for REST endpoints
from fastapi import FastAPI, HTTPException
# Import BaseModel and Field for remediation approval payload
from pydantic import BaseModel, Field

# Import settings, logger, graph runner, remediation executor, and schemas
from dataops_ai.core.config import settings
from dataops_ai.core.logging import get_logger
from dataops_ai.graph.builder import run_initial_workflow
from dataops_ai.graph.remediation_planner import execute_approved_remediation
from dataops_ai.schemas.incident import IncidentCreateRequest

# Initialize module logger
logger = get_logger(__name__)

# Keep lightweight in-memory store of workflow runs for local API testing
INCIDENT_RUN_STORE: dict[str, dict[str, Any]] = {}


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
# SECTION 3: APP FACTORY & ENDPOINTS
# ==========================================
# Build and configure FastAPI application instance
def create_app() -> FastAPI:
    application = FastAPI(
        title="DataOps AI Reliability & Governance API",
        version="0.4.0",
    )

    # Return service health and active configuration metadata
    @application.get("/health")
    def health_check() -> dict[str, str]:
        return {
            "status": "ok",
            "service": settings.app.name,
            "llm_provider": settings.llm.default_provider,
        }

    # Trigger investigation, lineage trace, RCA, Critic review, and remediation plan
    @application.post("/api/v1/incidents/analyze")
    def analyze_incident(request: IncidentCreateRequest) -> dict[str, Any]:
        incident_id = request.incident_id or f"INC-{uuid.uuid4().hex[:8].upper()}"
        payload = {
            **request.model_dump(mode="json"),
            "incident_id": incident_id,
        }
        result = run_initial_workflow(payload)
        INCIDENT_RUN_STORE[incident_id] = result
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
            logger.info(
                f"Operator '{decision.operator_id}' rejected remediation for '{incident_id}'",
                extra={"event_type": "remediation_rejected", "incident_id": incident_id},
            )
            return updated

        exec_updates = execute_approved_remediation(state, plan)
        updated = {
            **state,
            **exec_updates,
            "approved_by_operator": True,
        }
        INCIDENT_RUN_STORE[incident_id] = updated
        return updated

    return application


# Module-level FastAPI app instance used by uvicorn and tests
app = create_app()