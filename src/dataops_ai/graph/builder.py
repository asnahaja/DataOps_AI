# ==========================================
# SECTION 1: IMPORTS & LOGGER SETUP
# ==========================================
# Import uuid for generating unique workflow IDs
import uuid
# Import Path for checking local log or dataset files
from pathlib import Path
# Import Any for state dictionaries and metadata
from typing import Any

# Import END, START, and StateGraph from LangGraph
from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt

# Import settings, LLM request/registry, logger, state, and schemas
from dataops_ai.core.config import settings
from dataops_ai.core.llm_provider import LLMRequest
from dataops_ai.core.llm_registry import get_llm_provider
from dataops_ai.core.logging import get_logger
from dataops_ai.graph.lineage_and_critic import run_critic_review_node, run_lineage_trace_node
from dataops_ai.graph.quality_nodes import run_sandbox_quality_check_node
from dataops_ai.graph.remediation_planner import (
    build_remediation_plan_node,
    compute_remediation_plan_hash,
    execute_approved_remediation,
)
from dataops_ai.storage.checkpointer import get_checkpointer
from dataops_ai.graph.state import IncidentGraphState
from dataops_ai.schemas.incident import EvidenceItem, RCAReport

# Initialize module logger for graph execution
logger = get_logger(__name__)


# ==========================================
# SECTION 2: INITIAL INVESTIGATION TOOL
# ==========================================
# Inspect local logs/workspace context to produce real initial evidence
def inspect_incident_context(
    incident_id: str,
    dag_id: str,
    task_id: str,
    error_message: str,
    run_id: str | None = None,
    failure_type: str | None = None,
    occurred_at: str | None = None,
    airflow_metadata: dict[str, Any] | None = None,
) -> list[EvidenceItem]:
    """Collect API application-log and Airflow execution evidence."""

    # ----------------------------------
    # 1. DATAOPS API APPLICATION LOGS
    # ----------------------------------
    log_file = Path(settings.app.logs_dir) / f"{settings.app.name}.jsonl"

    matched_lines: list[str] = []

    if log_file.exists():
        lines = log_file.read_text(
            encoding="utf-8",
            errors="replace",
        ).splitlines()

        matched_lines = [
            line
            for line in lines[-50:]
            if incident_id in line or dag_id in line
        ]

    evidence_items = [
        EvidenceItem(
            evidence_id=f"EV-{incident_id}-001",
            incident_id=incident_id,
            source_type="pipeline",
            source_reference=str(log_file),
            evidence_type="api_application_log_context",
            structured_payload={
                "dag_id": dag_id,
                "task_id": task_id,
                "error_message": error_message,
                "log_scope": "dataops_api_application_logs",
                "log_file_exists": log_file.exists(),
                "recent_matching_log_count": len(matched_lines),
            },
        )
    ]

    # ----------------------------------
    # 2. AIRFLOW EXECUTION METADATA
    # ----------------------------------
    metadata = airflow_metadata or {}

    # Accept only the expected Airflow execution metadata fields.
    airflow_fields = {
        key: metadata.get(key)
        for key in (
            "try_number",
            "log_url",
            "hostname",
            "operator",
        )
        if metadata.get(key) is not None
    }

    # Do not create empty Airflow evidence for non-Airflow workflows.
    if airflow_fields:
        log_url = airflow_fields.get("log_url")

        evidence_items.append(
            EvidenceItem(
                evidence_id=f"EV-{incident_id}-AIRFLOW01",
                incident_id=incident_id,
                source_type="airflow",
                source_reference=(
                    str(log_url)
                    if log_url
                    else f"airflow://{dag_id}/{run_id or 'unknown'}/{task_id}"
                ),
                evidence_type="task_execution_metadata",
                structured_payload={
                    "dag_id": dag_id,
                    "run_id": run_id,
                    "task_id": task_id,
                    "failure_type": failure_type,
                    "error_message": error_message,
                    "occurred_at": occurred_at,
                    **airflow_fields,
                    "log_reference_available": bool(log_url),
                    "log_content_status": (
                        "REFERENCE_ONLY"
                        if log_url
                        else "NO_LOG_REFERENCE"
                    ),
                    "log_content_retrieved": False,
                },
            )
        )

    return evidence_items


# ==========================================
# SECTION 3: GRAPH NODES & WORKFLOW BUILDERS
# ==========================================
# Initialize investigation plan and workflow metadata
def _plan_node(state: IncidentGraphState) -> dict[str, Any]:
    workflow_id = state.get("workflow_id") or f"WF-{uuid.uuid4().hex[:10]}"
    plan = ["inspect_incident_context", "trace_lineage"]
    if state.get("dataset_path"):
        plan.append("sandbox_quality_check")
    plan.extend(["synthesize_rca", "critic_review", "plan_remediation"])

    logger.info(
        "Initialized Phase 4 investigation and remediation plan",
        extra={
            "event_type": "workflow_plan",
            "incident_id": state.get("incident_id"),
            "workflow_id": workflow_id,
            "node_name": "plan_investigation",
        },
    )
    return {
        "workflow_id": workflow_id,
        "investigation_plan": plan,
        "investigation_loops": int(state.get("investigation_loops", 0)),
        "workflow_status": "RUNNING",
        "incident_status": "INVESTIGATING",
        "current_node": "plan_investigation",
    }


# Run initial investigation tool and append structured evidence
def _investigate_node(state: IncidentGraphState) -> dict[str, Any]:
    evidence_items = inspect_incident_context(
        incident_id=state.get("incident_id", "INC-UNKNOWN"),
        dag_id=state.get("dag_id", "unknown_dag"),
        task_id=state.get("task_id", "unknown_task"),
        error_message=state.get(
            "error_message",
            "No error message provided",
        ),
        run_id=state.get("run_id"),
        failure_type=state.get("failure_type"),
        occurred_at=state.get("occurred_at"),
        airflow_metadata=state.get("metadata"),
    )

    return {
        "evidence_registry": [
            evidence.model_dump(mode="json")
            for evidence in evidence_items
        ],
        "current_node": "investigate_context",
    }


# Run DuckDB sandbox quality check when dataset_path is present in state
def _quality_node(state: IncidentGraphState) -> dict[str, Any]:
    dataset_path = state.get("dataset_path")
    if not dataset_path:
        return {"current_node": "sandbox_quality_check"}
    return run_sandbox_quality_check_node(
        state=state,
        dataset_path=str(dataset_path),
        table_name=str(state.get("sandbox_table_name") or "orders_incident_check"),
    )


# Route conditionally to sandbox_quality_check if dataset_path is provided, else synthesize_rca
def _route_after_lineage(state: IncidentGraphState) -> str:
    if state.get("dataset_path"):
        return "sandbox_quality_check"
    return "synthesize_rca"


# Synthesize structured RCA report grounded in collected evidence
def _rca_node(state: IncidentGraphState) -> dict[str, Any]:

    # Resolve configured LLM provider
    provider = get_llm_provider()

    # Collect investigation evidence
    evidence_items = state.get("evidence_registry", [])

    # Extract available evidence IDs
    evidence_ids = [
        item.get("evidence_id", "")
        for item in evidence_items
        if item.get("evidence_id")
    ]

    # Extract deterministic quality findings
    quality_summaries = [
        item.get("structured_payload")
        for item in evidence_items
        if item.get("source_type") == "quality"
    ]

    # Extract lineage findings
    lineage_summaries = [
        item.get("structured_payload")
        for item in evidence_items
        if item.get("source_type") == "lineage"
    ]

    # Extract Airflow task execution context
    airflow_summaries = [
        item.get("structured_payload")
        for item in evidence_items
        if item.get("source_type") == "airflow"
    ]

    # Build evidence-grounded RCA prompt
    prompt = (
        f"Analyze the following DataOps incident.\\n\\n"
        f"Incident ID: {state.get('incident_id')}\\n"
        f"DAG: {state.get('dag_id')}\\n"
        f"Task: {state.get('task_id')}\\n"
        f"Failure type: {state.get('failure_type')}\\n"
        f"Error: {state.get('error_message')}\\n\\n"
        f"Available evidence IDs: {evidence_ids}\\n"
        f"Lineage findings: {lineage_summaries}\\n"
        f"Quality findings: {quality_summaries}\\n"
        f"Airflow execution context: {airflow_summaries}\\n\\n"
        f"Previous critic feedback: {state.get('critic_feedback')}\\n\\n"
        "RCA requirements:\\n"
        "1. Base the diagnosis on supplied evidence.\\n"
        "2. Do not invent evidence or evidence IDs.\\n"
        "3. Cite only evidence that genuinely supports the primary cause.\\n"
        "4. Put contradictory evidence in contradicting_evidence_ids.\\n"
        "5. Acknowledge incomplete evidence and recommend further investigation.\\n"
        "6. Confidence MUST be a decimal between 0.0 and 1.0.\\n"
        "7. Represent 95 percent confidence as 0.95, NOT 95.\\n"
        "8. Never return confidence above 1.0."
        "9. Treat Airflow execution metadata as contextual evidence, "
        "not proof of the underlying root cause.\\n"
        "10. A log URL is only a reference unless its contents were "
        "actually retrieved and verified.\\n"
    )

    # Generate structured RCA using the configured provider
    llm_resp = provider.generate(
        LLMRequest(
            prompt=prompt,
            system_prompt=(
                "You are a DataOps reliability RCA specialist. "
                "Produce evidence-grounded root cause analysis. "
                "Follow the supplied JSON schema exactly. "
                "Confidence MUST be a decimal between 0.0 and 1.0. "
                "Use 0.95 for 95 percent confidence, never 95. "
                "Do not invent evidence or claim unsupported certainty."
            ),
            response_schema=RCAReport,
            metadata={
                "incident_id": state.get("incident_id"),
                "agent_name": "rca_agent",
                "failure_type": state.get("failure_type"),
                "evidence_registry": evidence_items,
            },
        )
    )

    # Require validated structured output
    if llm_resp.structured_output is None:
        raise RuntimeError(
            "LLM provider returned no validated structured RCA output."
        )

    rca_dict = llm_resp.structured_output

    # Preserve only citations returned by the validated RCA.
    # Do not automatically classify every collected item as supporting.
    return {
        "root_cause": rca_dict,
        "root_cause_confidence": float(
            rca_dict.get("confidence", 0.0)
        ),
        "current_node": "synthesize_rca",
    }


# Route after Critic review: retry investigation, pause at plan_remediation, or escalate to END
def _route_after_critic(state: IncidentGraphState) -> str:
    if state.get("critic_approved") is True:
        return "plan_remediation"
    if state.get("workflow_status") == "ESCALATED":
        return "end"
    return "reinvestigate"

def _stamp_remediation_plan_node(
    state: IncidentGraphState,
) -> dict[str, Any]:
    """Attach a stable plan ID and hash to the generated plan."""

    updates = build_remediation_plan_node(state)
    plan = updates.get("remediation_plan")

    if not isinstance(plan, dict):
        return updates

    incident_id = state.get("incident_id", "INC-UNKNOWN")
    plan_id = f"PLAN-{incident_id}"

    stamped_plan = {
        **plan,
        "plan_id": plan_id,
    }

    plan_hash = compute_remediation_plan_hash(stamped_plan)

    return {
        **updates,
        "remediation_plan": stamped_plan,
        "plan_id": plan_id,
        "plan_hash": plan_hash,
    }


def _approval_node(state: IncidentGraphState) -> dict[str, Any]:
    """Pause the graph and wait for an explicit human decision."""

    plan = state.get("remediation_plan")

    if not isinstance(plan, dict):
        return {
            "approval_status": "BLOCKED",
            "workflow_status": "COMPLETED",
            "final_status": state.get("final_status") or "NEEDS_HUMAN_REVIEW",
            "current_node": "await_human_approval",
        }

    expected_hash = compute_remediation_plan_hash(plan)

    if expected_hash != state.get("plan_hash"):
        raise ValueError(
            "Stored remediation plan hash does not match the current plan."
        )

    # LangGraph checkpoints execution here until Command(resume=...) arrives.
    decision = interrupt(
        {
            "incident_id": state.get("incident_id"),
            "plan_id": state.get("plan_id"),
            "plan_hash": expected_hash,
            "remediation_plan": plan,
            "message": "Human approval is required before remediation.",
        }
    )

    if not isinstance(decision, dict):
        raise ValueError("Invalid human approval decision.")

    if decision.get("plan_hash") != expected_hash:
        raise ValueError("Approval rejected: stale or modified plan hash.")

    operator_id = decision.get("operator_id")

    if not isinstance(operator_id, str) or not operator_id.strip():
        raise ValueError("Approval rejected: operator ID is missing.")

    if not isinstance(decision.get("approved"), bool):
        raise ValueError("Approval decision must be boolean.")

    decided_at = decision.get("decided_at")

    approval_record = {
        "approved": decision["approved"],
        "operator_id": operator_id.strip(),
        "notes": decision.get("notes"),
        "approved_at": decided_at,
        "plan_hash": expected_hash,
    }

    if decision["approved"]:
        return {
            "approval_status": "APPROVED",
            "approval_record": approval_record,
            "approved_at": decided_at,
            "workflow_status": "RUNNING",
            "current_node": "await_human_approval",
        }

    return {
        "approval_status": "REJECTED",
        "approval_record": approval_record,
        "approved_at": decided_at,
        "workflow_status": "COMPLETED",
        "final_status": "REMEDIATION_REJECTED",
        "remediation_result": {
            "status": "REJECTED_BY_OPERATOR",
            "operator_id": operator_id.strip(),
            "notes": decision.get("notes"),
        },
        "current_node": "await_human_approval",
    }


def _route_after_approval(state: IncidentGraphState) -> str:
    if state.get("approval_status") == "APPROVED":
        return "execute_remediation"

    return "end"


def _execute_remediation_node(
    state: IncidentGraphState,
) -> dict[str, Any]:
    """Execute only after the approval node has validated the decision."""

    plan = state.get("remediation_plan")

    if not isinstance(plan, dict):
        raise ValueError("Cannot execute remediation without a valid plan.")

    return execute_approved_remediation(state, plan)


# Assemble and compile the Phase 4 LangGraph StateGraph
def build_graph(checkpointer: Any = None):
    """Build and compile the incident workflow with checkpoint support."""

    graph = StateGraph(IncidentGraphState)

    graph.add_node("plan_investigation", _plan_node)
    graph.add_node("investigate_context", _investigate_node)
    graph.add_node("trace_lineage", run_lineage_trace_node)
    graph.add_node("sandbox_quality_check", _quality_node)
    graph.add_node("synthesize_rca", _rca_node)
    graph.add_node("critic_review", run_critic_review_node)

    graph.add_node("plan_remediation", _stamp_remediation_plan_node)
    graph.add_node("await_human_approval", _approval_node)
    graph.add_node("execute_remediation", _execute_remediation_node)

    graph.add_edge(START, "plan_investigation")
    graph.add_edge("plan_investigation", "investigate_context")
    graph.add_edge("investigate_context", "trace_lineage")

    graph.add_conditional_edges(
        "trace_lineage",
        _route_after_lineage,
        {
            "sandbox_quality_check": "sandbox_quality_check",
            "synthesize_rca": "synthesize_rca",
        },
    )

    graph.add_edge("sandbox_quality_check", "synthesize_rca")
    graph.add_edge("synthesize_rca", "critic_review")

    graph.add_conditional_edges(
        "critic_review",
        _route_after_critic,
        {
            "reinvestigate": "trace_lineage",
            "plan_remediation": "plan_remediation",
            "end": END,
        },
    )

    graph.add_edge("plan_remediation", "await_human_approval")

    graph.add_conditional_edges(
        "await_human_approval",
        _route_after_approval,
        {
            "execute_remediation": "execute_remediation",
            "end": END,
        },
    )

    graph.add_edge("execute_remediation", END)

    active_checkpointer = (
        checkpointer if checkpointer is not None else get_checkpointer()
    )

    return graph.compile(checkpointer=active_checkpointer)


def _workflow_config(thread_id: str) -> dict[str, Any]:
    return {
        "configurable": {
            "thread_id": thread_id,
        }
    }


def run_initial_workflow(
    incident_data: dict[str, Any],
    *,
    thread_id: str | None = None,
    checkpointer: Any = None,
) -> dict[str, Any]:
    """Start an incident workflow under a stable checkpoint thread."""

    incident_id = incident_data.get("incident_id") or (
        f"INC-{uuid.uuid4().hex[:8].upper()}"
    )

    active_thread_id = thread_id or incident_data.get("thread_id") or incident_id

    payload = {
        **incident_data,
        "incident_id": incident_id,
        "thread_id": active_thread_id,
    }

    compiled = build_graph(checkpointer=checkpointer)

    return compiled.invoke(
        payload,
        config=_workflow_config(active_thread_id),
    )


def get_workflow_snapshot(
    thread_id: str,
    *,
    checkpointer: Any = None,
):
    """Retrieve the latest checkpointed workflow state."""

    compiled = build_graph(checkpointer=checkpointer)

    return compiled.get_state(_workflow_config(thread_id))


def resume_workflow(
    thread_id: str,
    decision: dict[str, Any],
    *,
    checkpointer: Any = None,
) -> dict[str, Any]:
    """Resume a paused workflow with an explicit approval decision."""

    compiled = build_graph(checkpointer=checkpointer)

    return compiled.invoke(
        Command(resume=decision),
        config=_workflow_config(thread_id),
    )

def continue_workflow(thread_id: str, *, checkpointer=None):
    """
    Continue an interrupted LangGraph workflow from its
    existing checkpoint without supplying a new initial state.
    """
    compiled = build_graph(checkpointer=checkpointer)

    return compiled.invoke(
        None,
        config=_workflow_config(thread_id),
    )

def run_quality_rca_workflow(
    incident_data: dict[str, Any],
    dataset_path: str | Path,
    table_name: str = "orders_incident_check",
) -> dict[str, Any]:

    payload = {
        **incident_data,
        "dataset_path": str(dataset_path),
        "sandbox_table_name": table_name,
    }

    return run_initial_workflow(payload)