# ==========================================
# SECTION 1: IMPORTS & APP SETUP
# ==========================================
# Import uuid for generating incident IDs when omitted
import uuid
# Import Any for JSON response dictionaries
from typing import Any

# Import FastAPI for building the backend service
from fastapi import FastAPI

# Import settings, structured logging, and Phase 1 graph runner
from dataops_ai.core.config import settings
from dataops_ai.core.logging import configure_logging, get_logger
from dataops_ai.graph.builder import run_initial_workflow
from dataops_ai.schemas.incident import IncidentCreateRequest

# Initialize module logger for FastAPI endpoints
logger = get_logger(__name__)


# ==========================================
# SECTION 2: APPLICATION FACTORY & ROUTES
# ==========================================
# Build and configure the FastAPI application instance
def create_app() -> FastAPI:
    # Initialize structured logging once when creating the app
    configure_logging()
    # Instantiate FastAPI app with metadata from settings
    application = FastAPI(
        title=settings.app.name,
        version="0.1.0",
        description="DataOps AI local API for health checks and initial incident workflow runs",
    )

    # Register liveness/readiness health endpoint
    @application.get("/health")
    def health() -> dict[str, Any]:
        # Return basic service and active provider status
        return {
            "status": "ok",
            "service": settings.app.name,
            "environment": settings.app_env,
            "llm_provider": settings.llm_provider,
        }

    # Register initial Phase 1 incident workflow trigger endpoint
    @application.post("/api/v1/incidents/analyze")
    def analyze_incident(payload: IncidentCreateRequest) -> dict[str, Any]:
        # Generate a traceable incident ID for this run
        incident_id = f"INC-{uuid.uuid4().hex[:8].upper()}"
        # Execute initial LangGraph investigation workflow
        state_result = run_initial_workflow(
            {
                "incident_id": incident_id,
                "pipeline_id": payload.pipeline_id,
                "dag_id": payload.dag_id,
                "run_id": payload.run_id,
                "task_id": payload.task_id,
                "failure_type": payload.failure_type,
                "severity": payload.severity,
                "error_message": payload.error_message,
            }
        )
        # Return incident ID and workflow outputs
        return {
            "incident_id": incident_id,
            "workflow_id": state_result.get("workflow_id"),
            "workflow_status": state_result.get("workflow_status"),
            "final_status": state_result.get("final_status"),
            "root_cause": state_result.get("root_cause"),
        }

    # Return configured FastAPI app
    return application


# Create module-level ASGI app object for uvicorn
app = create_app()