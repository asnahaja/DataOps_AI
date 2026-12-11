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

# Import settings, LLM request/registry, logger, state, and schemas
from dataops_ai.core.config import settings
from dataops_ai.core.llm_provider import LLMRequest
from dataops_ai.core.llm_registry import get_llm_provider
from dataops_ai.core.logging import get_logger
from dataops_ai.graph.lineage_and_critic import run_critic_review_node, run_lineage_trace_node
from dataops_ai.graph.quality_nodes import run_sandbox_quality_check_node
from dataops_ai.graph.remediation_planner import build_remediation_plan_node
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
) -> EvidenceItem:
    # Resolve log file path from configured workspace log directory
    log_file = Path(settings.app.logs_dir) / f"{settings.app.name}.jsonl"
    # Read recent matching log lines safely if log file exists
    matched_lines: list[str] = []
    if log_file.exists():
        lines = log_file.read_text(encoding="utf-8", errors="replace").splitlines()
        matched_lines = [line for line in lines[-50:] if incident_id in line or dag_id in line]

    # Build typed EvidenceItem with real workspace/log inspection data
    return EvidenceItem(
        evidence_id=f"EV-{incident_id}-001",
        incident_id=incident_id,
        source_type="pipeline",
        source_reference=str(log_file),
        evidence_type="task_failure_context",
        structured_payload={
            "dag_id": dag_id,
            "task_id": task_id,
            "error_message": error_message,
            "log_file_exists": log_file.exists(),
            "recent_matching_log_count": len(matched_lines),
        },
    )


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
    evidence = inspect_incident_context(
        incident_id=state.get("incident_id", "INC-UNKNOWN"),
        dag_id=state.get("dag_id", "unknown_dag"),
        task_id=state.get("task_id", "unknown_task"),
        error_message=state.get("error_message", "No error message provided"),
    )
    return {
        "evidence_registry": [evidence.model_dump(mode="json")],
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


# Synthesize structured RCA report grounded in collected evidence IDs
def _rca_node(state: IncidentGraphState) -> dict[str, Any]:
    provider = get_llm_provider()
    evidence_items = state.get("evidence_registry", [])
    evidence_ids = [item.get("evidence_id", "") for item in evidence_items if item.get("evidence_id")]
    quality_summaries = [
        item.get("structured_payload")
        for item in evidence_items
        if item.get("source_type") == "quality"
    ]
    lineage_summaries = [
        item.get("structured_payload")
        for item in evidence_items
        if item.get("source_type") == "lineage"
    ]

    prompt = (
        f"Incident: {state.get('incident_id')} | DAG: {state.get('dag_id')} | "
        f"Task: {state.get('task_id')} | Failure: {state.get('failure_type')} | "
        f"Error: {state.get('error_message')} | Evidence IDs: {evidence_ids} | "
        f"Lineage: {lineage_summaries} | Quality Findings: {quality_summaries} | "
        f"Prior Critic Feedback: {state.get('critic_feedback')}"
    )
    llm_resp = provider.generate(
        LLMRequest(
            prompt=prompt,
            system_prompt="You are a DataOps reliability RCA assistant. Return concise structured RCA grounded in evidence IDs.",
            response_schema=RCAReport,
            metadata={"incident_id": state.get("incident_id"), "agent_name": "rca_agent"},
        )
    )

    rca_dict = llm_resp.structured_output or RCAReport(
        primary_cause=state.get("failure_type", "pipeline_failure"),
        alternative_hypotheses=["Upstream data issue", "Transient execution fault"],
        confidence=0.75,
        supporting_evidence_ids=evidence_ids,
        contradicting_evidence_ids=[],
        explanation=llm_resp.content,
        recommended_next_steps=["Inspect deterministic quality and lineage findings"],
    ).model_dump(mode="json")

    existing_citations = list(rca_dict.get("supporting_evidence_ids", []))
    for ev_id in evidence_ids:
        if ev_id not in existing_citations:
            existing_citations.append(ev_id)
    rca_dict["supporting_evidence_ids"] = existing_citations

    return {
        "root_cause": rca_dict,
        "root_cause_confidence": float(rca_dict.get("confidence", 0.0)),
        "current_node": "synthesize_rca",
    }


# Route after Critic review: retry investigation, pause at plan_remediation, or escalate to END
def _route_after_critic(state: IncidentGraphState) -> str:
    if state.get("critic_approved") is True:
        return "plan_remediation"
    if state.get("workflow_status") == "ESCALATED":
        return "end"
    return "reinvestigate"


# Assemble and compile the Phase 4 LangGraph StateGraph
def build_graph():
    graph = StateGraph(IncidentGraphState)
    graph.add_node("plan_investigation", _plan_node)
    graph.add_node("investigate_context", _investigate_node)
    graph.add_node("trace_lineage", run_lineage_trace_node)
    graph.add_node("sandbox_quality_check", _quality_node)
    graph.add_node("synthesize_rca", _rca_node)
    graph.add_node("critic_review", run_critic_review_node)
    graph.add_node("plan_remediation", build_remediation_plan_node)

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
    graph.add_edge("plan_remediation", END)

    return graph.compile()


# Helper to execute the workflow from an incident dictionary
def run_initial_workflow(incident_data: dict[str, Any]) -> dict[str, Any]:
    compiled = build_graph()
    return compiled.invoke(incident_data)


# Convenience helper to run RCA with a sample dataset loaded into DuckDBSandbox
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