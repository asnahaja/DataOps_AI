
# ==========================================
# SECTION 1: IMPORTS & FASTAPI APP SETUP
# ==========================================

import os
import hashlib
import json
import secrets
import time
import uuid

from typing import Any
from datetime import datetime, timezone
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Header
from fastapi.responses import JSONResponse, Response
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, generate_latest
from pydantic import BaseModel, Field

from dataops_ai.core.config import settings
from dataops_ai.core.logging import get_logger

from dataops_ai.graph.builder import (
    continue_workflow,
    get_workflow_snapshot,
    resume_workflow,
    run_initial_workflow,
)

from dataops_ai.schemas.incident import IncidentCreateRequest
from dataops_ai.schemas.airflow import AirflowFailureEvent
from dataops_ai.storage.postgres_store import PostgresOperationalStore

from dataops_ai.storage.checkpointer import (
    close_checkpointer,
    get_checkpointer,
)


logger = get_logger(__name__)

# Lightweight in-memory store for local API inspection.
INCIDENT_RUN_STORE: dict[str, dict[str, Any]] = {}

# Prometheus operational metrics.
INCIDENTS_ANALYZED = Counter(
    "dataops_incidents_analyzed",
    "Total number of incidents analyzed.",
)
REMEDIATIONS_APPROVED = Counter(
    "dataops_remediations_approved",
    "Total number of remediation approvals.",
)
REMEDIATIONS_REJECTED = Counter(
    "dataops_remediations_rejected",
    "Total number of remediation rejections.",
)
ACTIVE_INCIDENTS = Gauge(
    "dataops_active_incidents_in_memory",
    "Number of incidents currently held in application memory.",
)


# ==========================================
# SECTION 2: API REQUEST SCHEMAS
# ==========================================

class RemediationApprovalRequest(BaseModel):
    model_config = {"extra": "forbid"}

    approved: bool = Field(...)
    operator_id: str = Field(..., min_length=1)
    plan_hash: str = Field(..., min_length=64, max_length=64)
    notes: str | None = Field(default=None)


# ==========================================
# SECTION 3: OPTIONAL POSTGRES PERSISTENCE
# ==========================================

def _sync_to_postgres_if_configured(
    incident_id: str,
    state: dict[str, Any],
    actor: str,
    event_type: str,
    details: dict[str, Any],
) -> None:

    if not settings.database_url:
        return

    try:
        store = PostgresOperationalStore(
            database_url=settings.database_url
        )

        store.upsert_incident(
            {
                "incident_id": incident_id,
                "pipeline_id": state.get("pipeline_id", "unknown"),
                "dag_id": state.get("dag_id", "unknown"),
                "run_id": state.get("run_id", "unknown"),
                "task_id": state.get("task_id", "unknown"),
                "failure_type": state.get("failure_type", "unknown"),
                "severity": state.get("severity", "MEDIUM"),
                "status": (
                    state.get("final_status")
                    or state.get("incident_status", "OPEN")
                ),
                "summary": state.get(
                    "error_message",
                    "Incident recorded",
                ),
                "approval_status": state.get("approval_status"),
            }
        )

        # Persist collected evidence.
        for evidence in state.get("evidence_registry", []):
            if hasattr(evidence, "model_dump"):
                evidence = evidence.model_dump()

            store.upsert_incident_evidence(
                {
                    **evidence,
                    "incident_id": incident_id,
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
            extra={
                "event_type": "postgres_sync_skipped",
                "incident_id": incident_id,
            },
        )


# ==========================================
# SECTION 4: WORKFLOW CHECKPOINT HELPERS
# ==========================================

def _snapshot_has_checkpoint(snapshot: Any) -> bool:
    """
    Determine whether LangGraph has previously checkpointed
    a workflow for this thread.

    A new thread normally has empty values, no pending nodes,
    and no checkpoint creation timestamp.
    """

    if snapshot is None:
        return False

    return bool(
        getattr(snapshot, "created_at", None)
        or getattr(snapshot, "values", None)
        or getattr(snapshot, "next", None)
    )


def _get_recovered_workflow_result(
    incident_id: str,
    workflow_payload: dict[str, Any],
) -> dict[str, Any]:
    """
    Recover an Airflow workflow using its existing LangGraph
    checkpoint instead of blindly starting it again.

    Cases:
    1. No checkpoint:
       Start a new workflow.

    2. Waiting for human approval:
       Return the existing paused state.

    3. Other pending graph nodes:
       Continue from the existing checkpoint.

    4. Completed checkpoint:
       Return its existing state without rerunning the graph.
    """

    snapshot = get_workflow_snapshot(incident_id)

    if not _snapshot_has_checkpoint(snapshot):
        logger.info(
            "Starting new Airflow investigation",
            extra={"incident_id": incident_id},
        )

        return run_initial_workflow(
            workflow_payload,
            thread_id=incident_id,
        )

    state = dict(snapshot.values or {})
    pending_nodes = tuple(snapshot.next or ())

    if "await_human_approval" in pending_nodes:
        logger.info(
            "Recovered Airflow workflow awaiting human approval",
            extra={"incident_id": incident_id},
        )
        return state

    if not pending_nodes:
        logger.info(
            "Recovered completed Airflow workflow checkpoint",
            extra={"incident_id": incident_id},
        )
        return state

    logger.info(
        "Continuing interrupted Airflow workflow from checkpoint",
        extra={
            "incident_id": incident_id,
            "pending_nodes": list(pending_nodes),
        },
    )

    return continue_workflow(incident_id)


# ==========================================
# SECTION 5: APPLICATION LIFECYCLE
# ==========================================

@asynccontextmanager
async def lifespan(application: FastAPI):

    # Initialize the configured LangGraph checkpointer.
    get_checkpointer()

    yield

    # Release shared checkpointer resources.
    close_checkpointer()


# ==========================================
# SECTION 6: APP FACTORY & ENDPOINTS
# ==========================================

def create_app() -> FastAPI:

    application = FastAPI(
        title="DataOps AI Reliability & Governance API",
        version="0.5.0",
        lifespan=lifespan,
    )

    # --------------------------------------
    # HEALTH CHECK
    # --------------------------------------

    @application.get("/health")
    def health_check() -> dict[str, str]:

        return {
            "status": "ok",
            "service": settings.app.name,
            "llm_provider": settings.llm.default_provider,
        }

    # --------------------------------------
    # SERVICE METRICS
    # --------------------------------------

    @application.get("/metrics")
    def metrics_endpoint() -> Response:

        ACTIVE_INCIDENTS.set(len(INCIDENT_RUN_STORE))

        return Response(
            content=generate_latest(),
            media_type=CONTENT_TYPE_LATEST,
        )

    # --------------------------------------
    # LIST INCIDENTS
    # --------------------------------------

    @application.get("/api/v1/incidents")
    def list_incidents() -> list[dict[str, Any]]:

        if settings.database_url:
            try:
                store = PostgresOperationalStore(
                    database_url=settings.database_url
                )

                return store.list_incidents()

            except Exception as exc:
                logger.exception(
                    "Failed to retrieve incidents from PostgreSQL"
                )

                raise HTTPException(
                    status_code=503,
                    detail="Incident storage is temporarily unavailable.",
                ) from exc

        # In-memory fallback for database-free testing.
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

    # ======================================
    # AIRFLOW FAILURE WEBHOOK
    # ======================================

    @application.post("/api/v1/webhooks/airflow/failure")
    def receive_airflow_failure(
        event: AirflowFailureEvent,
        x_airflow_webhook_secret: str | None = Header(
            default=None,
            alias="X-Airflow-Webhook-Secret",
        ),
    ) -> Any:

        # ----------------------------------
        # 1. AUTHENTICATION
        # ----------------------------------

        configured_secret = settings.airflow_webhook_secret

        if not configured_secret:
            raise HTTPException(
                status_code=503,
                detail="Airflow webhook authentication is not configured.",
            )

        if not x_airflow_webhook_secret or not secrets.compare_digest(
            x_airflow_webhook_secret,
            configured_secret,
        ):
            raise HTTPException(
                status_code=401,
                detail="Invalid webhook authentication.",
            )

        # Durable storage is mandatory for retry-safe webhooks.
        if not settings.database_url:
            raise HTTPException(
                status_code=503,
                detail="Durable PostgreSQL storage is required for Airflow webhooks.",
            )

        # ----------------------------------
        # 2. CANONICAL PAYLOAD HASH
        # ----------------------------------

        canonical_payload = json.dumps(
            event.model_dump(mode="json"),
            sort_keys=True,
            separators=(",", ":"),
        )

        payload_hash = hashlib.sha256(
            canonical_payload.encode("utf-8")
        ).hexdigest()

        # ----------------------------------
        # 3. STABLE INCIDENT IDENTIFIER
        # ----------------------------------

        incident_suffix = hashlib.sha256(
            event.event_id.encode("utf-8")
        ).hexdigest()[:16].upper()

        proposed_incident_id = f"INC-AF-{incident_suffix}"

        store = PostgresOperationalStore(
            database_url=settings.database_url
        )

        # ----------------------------------
        # 4. CLAIM WEBHOOK EVENT
        # ----------------------------------

        try:

            claim = store.claim_webhook_event(
                event_id=event.event_id,
                payload_hash=payload_hash,
                incident_id=proposed_incident_id,
            )

        except ValueError as exc:
            raise HTTPException(
                status_code=409,
                detail=str(exc),
            ) from exc

        except Exception as exc:
            logger.exception(
                "Could not claim Airflow webhook event"
            )

            raise HTTPException(
                status_code=503,
                detail="Webhook event storage is temporarily unavailable.",
            ) from exc

        incident_id = claim["incident_id"]
        claim_token = claim.get("claim_token")

        # ----------------------------------
        # 5. COMPLETED DUPLICATE
        # ----------------------------------

        if (
            not claim["claimed"]
            and claim["status"] == "COMPLETED"
        ):

            if not isinstance(claim.get("response"), dict):
                logger.error(
                    "Completed Airflow webhook has no valid stored response",
                    extra={"event_id": event.event_id},
                )

                raise HTTPException(
                    status_code=503,
                    detail="Stored webhook response is unavailable.",
                )

            return JSONResponse(
                status_code=200,
                content=claim["response"],
            )

        # ----------------------------------
        # 6. ACTIVE DUPLICATE
        # ----------------------------------

        if not claim["claimed"]:

            return JSONResponse(
                status_code=202,
                content={
                    "status": "processing",
                    "incident_id": incident_id,
                    "event_id": event.event_id,
                },
            )

        # A successfully claimed event must have a fencing token.
        if not claim_token:
            raise HTTPException(
                status_code=503,
                detail="Webhook claim token is unavailable.",
            )

        # ----------------------------------
        # 7. INCIDENT RECORD
        # ----------------------------------

        incident_record = {
            "incident_id": incident_id,
            "pipeline_id": event.pipeline_id,
            "dag_id": event.dag_id,
            "run_id": event.run_id,
            "task_id": event.task_id,
            "failure_type": event.failure_type,
            "severity": event.severity,
            "status": "OPEN",
            "summary": event.error_message,
            "approval_status": None,
        }

        try:

            # ----------------------------------
            # 8. INITIAL INCIDENT PERSISTENCE
            # ----------------------------------

            store.upsert_incident(incident_record)

            store.record_audit_event(
                incident_id=incident_id,
                actor="airflow",
                event_type="airflow_failure_received",
                idempotency_key=f"airflow:{event.event_id}:received",
                details={
                    "event_id": event.event_id,
                    "occurred_at": (
                        event.occurred_at.isoformat()
                        if event.occurred_at
                        else None
                    ),
                    "metadata": event.metadata,
                },
            )

            # ----------------------------------
            # 9. WORKFLOW INPUT
            # ----------------------------------

            workflow_payload = {
                **incident_record,
                "error_message": event.error_message,
                "metadata": event.metadata,
                "occurred_at": (
                    event.occurred_at.isoformat()
                    if event.occurred_at
                    else None
                ),
            }

            # ----------------------------------
            # 10. CHECKPOINT-AWARE EXECUTION
            # ----------------------------------

            start_ts = time.perf_counter()

            result = _get_recovered_workflow_result(
                incident_id=incident_id,
                workflow_payload=workflow_payload,
            )

            # Remove LangGraph interrupt objects from API output.
            result.pop("__interrupt__", None)

            result["approval_required"] = (
                result.get("approval_status") == "PENDING_APPROVAL"
            )

            result["latency_ms"] = round(
                (time.perf_counter() - start_ts) * 1000,
                2,
            )

            # ----------------------------------
            # 11. PERSIST WORKFLOW RESULT
            # ----------------------------------

            store.upsert_incident(
                {
                    **incident_record,
                    "status": (
                        result.get("final_status")
                        or result.get("incident_status")
                        or "OPEN"
                    ),
                    "approval_status": result.get("approval_status"),
                }
            )

            # Persist investigation evidence.
            for evidence in result.get("evidence_registry", []):

                if hasattr(evidence, "model_dump"):
                    evidence = evidence.model_dump(mode="json")

                store.upsert_incident_evidence(
                    {
                        **evidence,
                        "incident_id": incident_id,
                    }
                )

            # ----------------------------------
            # 12. ANALYSIS AUDIT EVENT
            # ----------------------------------

            store.record_audit_event(
                incident_id=incident_id,
                workflow_id=result.get("workflow_id"),
                actor="langgraph_orchestrator",
                event_type="airflow_incident_analyzed",
                idempotency_key=f"airflow:{event.event_id}:analyzed",
                details={
                    "event_id": event.event_id,
                    "final_status": result.get("final_status"),
                    "approval_required": result["approval_required"],
                    "latency_ms": result["latency_ms"],
                },
            )

            # ----------------------------------
            # 13. BUILD WEBHOOK RESPONSE
            # ----------------------------------

            response = {
                "status": "accepted",
                "event_id": event.event_id,
                "incident_id": incident_id,
                "workflow_status": (
                    result.get("final_status")
                    or result.get("incident_status")
                    or "UNKNOWN"
                ),
                "approval_required": result["approval_required"],
                "latency_ms": result["latency_ms"],
            }

            # ----------------------------------
            # 14. COMPLETE CLAIM
            # ----------------------------------

            # The claim token prevents a stale worker from completing
            # an event after another worker has reclaimed it.
            store.complete_webhook_event(
                event_id=event.event_id,
                claim_token=claim_token,
                response=response,
            )

            INCIDENT_RUN_STORE[incident_id] = result

            INCIDENTS_ANALYZED.inc()

            return JSONResponse(
                status_code=202,
                content=response,
            )

        except Exception as exc:

            logger.exception(
                "Airflow webhook processing failed",
                extra={
                    "event_id": event.event_id,
                    "incident_id": incident_id,
                },
            )

            # Only the current claim owner can mark the event failed.
            try:
                store.fail_webhook_event(
                    event_id=event.event_id,
                    claim_token=claim_token,
                    error_message=str(exc),
                )

            except Exception:
                logger.exception(
                    "Could not mark Airflow webhook event as failed",
                    extra={"event_id": event.event_id},
                )

            raise HTTPException(
                status_code=503,
                detail="Airflow event processing failed. The event can be retried.",
            ) from exc

    # ======================================
    # INCIDENT ANALYSIS ENDPOINT
    # ======================================

    @application.post("/api/v1/incidents/analyze")
    def analyze_incident(
        request: IncidentCreateRequest,
    ) -> dict[str, Any]:

        start_ts = time.perf_counter()

        incident_id = f"INC-{uuid.uuid4().hex[:8].upper()}"

        payload = {
            **request.model_dump(mode="json"),
            "incident_id": incident_id,
        }

        result = run_initial_workflow(
            payload,
            thread_id=incident_id,
        )

        # The checkpoint contains the authoritative workflow state.
        result.pop("__interrupt__", None)

        result["approval_required"] = (
            result.get("approval_status") == "PENDING_APPROVAL"
        )

        elapsed_ms = round(
            (time.perf_counter() - start_ts) * 1000,
            2,
        )

        result["latency_ms"] = elapsed_ms

        INCIDENT_RUN_STORE[incident_id] = result

        INCIDENTS_ANALYZED.inc()

        _sync_to_postgres_if_configured(
            incident_id=incident_id,
            state=result,
            actor="langgraph_orchestrator",
            event_type="incident_analyzed",
            details={
                "final_status": result.get("final_status"),
                "latency_ms": elapsed_ms,
            },
        )

        return result

    # ======================================
    # HUMAN-IN-THE-LOOP APPROVAL ENDPOINT
    # ======================================

    @application.post(
        "/api/v1/incidents/{incident_id}/remediate/approve"
    )
    def approve_remediation(
        incident_id: str,
        decision: RemediationApprovalRequest,
    ) -> dict[str, Any]:

        snapshot = get_workflow_snapshot(incident_id)

        if not snapshot or not snapshot.values:
            raise HTTPException(
                status_code=404,
                detail=f"Incident '{incident_id}' not found.",
            )

        state = snapshot.values

        current_hash = state.get("plan_hash")

        if not current_hash or decision.plan_hash != current_hash:
            raise HTTPException(
                status_code=409,
                detail="Plan hash mismatch. The approval is stale or invalid.",
            )

        operator_id = decision.operator_id.strip()

        if not operator_id:
            raise HTTPException(
                status_code=422,
                detail="operator_id must contain a non-whitespace character.",
            )

        store = None
        existing_decision = None

        # ----------------------------------
        # 1. RETRIEVE DURABLE DECISION
        # ----------------------------------

        if settings.database_url:

            try:
                store = PostgresOperationalStore(
                    database_url=settings.database_url
                )


                existing_decision = store.get_approval_decision(
                    incident_id,
                    current_hash,
                )

            except Exception as exc:
                logger.exception(
                    "Could not retrieve durable approval decision",
                    extra={"incident_id": incident_id},
                )

                raise HTTPException(
                    status_code=503,
                    detail="Approval persistence is unavailable. No workflow action was taken.",
                ) from exc

        # ----------------------------------
        # 2. IDEMPOTENT RETRY
        # ----------------------------------

        if existing_decision is not None:

            same_decision = (
                existing_decision["approved"] == decision.approved
                and existing_decision["operator_id"] == operator_id
                and existing_decision["notes"] == decision.notes
            )

            if not same_decision:
                raise HTTPException(
                    status_code=409,
                    detail="A different decision is already recorded for this incident and plan.",
                )

            # If the graph already resumed, repair the operational
            # projection and return the checkpointed state.
            if "await_human_approval" not in snapshot.next:

                if store is not None:

                    try:
                        store.persist_approval_outcome(
                            incident_id,
                            state,
                        )

                    except Exception as exc:
                        logger.exception(
                            "Could not synchronize approval outcome",
                            extra={"incident_id": incident_id},
                        )

                        raise HTTPException(
                            status_code=503,
                            detail="The decision is recorded, but incident status synchronization failed. Retry the same request.",
                        ) from exc

                return state

        # ----------------------------------
        # 3. VERIFY APPROVAL STATE
        # ----------------------------------

        if "await_human_approval" not in snapshot.next:
            raise HTTPException(
                status_code=409,
                detail="Workflow is not waiting for human approval.",
            )

        if state.get("approval_status") != "PENDING_APPROVAL":
            raise HTTPException(
                status_code=409,
                detail="Incident does not have a pending approval.",
            )

        if state.get("critic_approved") is not True:
            raise HTTPException(
                status_code=403,
                detail="Remediation blocked because the Critic has not approved the RCA.",
            )

        decided_at = datetime.now(timezone.utc).isoformat()

        decision_payload = {
            "approved": decision.approved,
            "operator_id": operator_id,
            "notes": decision.notes,
            "plan_hash": decision.plan_hash,
            "decided_at": (
                existing_decision["decided_at"].isoformat()
                if (
                    existing_decision is not None
                    and hasattr(
                        existing_decision["decided_at"],
                        "isoformat",
                    )
                )
                else (
                    existing_decision["decided_at"]
                    if existing_decision is not None
                    else decided_at
                )
            ),
        }

        # ----------------------------------
        # 4. PERSIST DECISION BEFORE RESUME
        # ----------------------------------

        if store is not None and existing_decision is None:

            incident_record = {
                "incident_id": incident_id,
                "pipeline_id": state.get("pipeline_id", "unknown"),
                "dag_id": state.get("dag_id", "unknown"),
                "run_id": state.get("run_id", "unknown"),
                "task_id": state.get("task_id", "unknown"),
                "failure_type": state.get("failure_type", "unknown"),
                "severity": state.get("severity", "MEDIUM"),
                "status": state.get(
                    "final_status",
                    "AWAITING_APPROVAL",
                ),
                "summary": state.get(
                    "error_message",
                    "Incident recorded",
                ),
                "approval_status": state.get("approval_status"),
            }

            try:
                store.record_approval_decision(
                    incident_id=incident_id,
                    plan_hash=current_hash,
                    approved=decision.approved,
                    operator_id=operator_id,
                    notes=decision.notes,
                    decided_at=decision_payload["decided_at"],
                    incident_record=incident_record,
                    workflow_id=state.get("workflow_id"),
                )

            except ValueError as exc:
                raise HTTPException(
                    status_code=409,
                    detail=str(exc),
                ) from exc

            except Exception as exc:
                logger.exception(
                    "Could not persist approval decision",
                    extra={"incident_id": incident_id},
                )

                raise HTTPException(
                    status_code=503,
                    detail="Approval could not be durably recorded. The workflow was not resumed.",
                ) from exc

        # ----------------------------------
        # 5. RESUME LANGGRAPH
        # ----------------------------------

        try:
            updated = resume_workflow(
                thread_id=incident_id,
                decision=decision_payload,
            )

        except (ValueError, PermissionError) as exc:
            raise HTTPException(
                status_code=409,
                detail=str(exc),
            ) from exc

        updated.pop("__interrupt__", None)

        INCIDENT_RUN_STORE[incident_id] = updated

        if decision.approved:
            REMEDIATIONS_APPROVED.inc()
        else:
            REMEDIATIONS_REJECTED.inc()

        # ----------------------------------
        # 6. PERSIST FINAL OUTCOME
        # ----------------------------------

        if store is not None:

            try:
                store.persist_approval_outcome(
                    incident_id,
                    updated,
                )

            except Exception as exc:
                logger.exception(
                    "Could not persist post-approval workflow outcome",
                    extra={"incident_id": incident_id},
                )

                raise HTTPException(
                    status_code=503,
                    detail="The decision is recorded and the workflow resumed, but status synchronization failed. Retry the same request.",
                ) from exc

        return updated

    return application


# ==========================================
# SECTION 7: MODULE-LEVEL FASTAPI APP
# ==========================================

app = create_app()
