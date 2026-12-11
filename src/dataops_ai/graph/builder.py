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
from dataops_ai.graph.quality_nodes import run_sandbox_quality_check_node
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
    # Generate workflow_id if not already supplied
    workflow_id = state.get("workflow_id") or f"WF-{uuid.uuid4().hex[:10]}"
    # Build investigation plan including deterministic sandbox check when dataset is provided
    plan = ["inspect_incident_context"]
    if state.get("dataset_path"):
        plan.append("sandbox_quality_check")
    plan.append("synthesize_rca")

    # Log plan creation with incident and workflow context
    logger.info(
        "Initialized investigation plan",
        extra={
            "event_type": "workflow_plan",
            "incident_id": state.get("incident_id"),
            "workflow_id": workflow_id,
            "node_name": "plan_investigation",
        },
    )
    # Return updated state fields
    return {
        "workflow_id": workflow_id,
        "investigation_plan": plan,
        "workflow_status": "RUNNING",
        "incident_status": "INVESTIGATING",
        "current_node": "plan_investigation",
    }


# Run initial investigation tool and append structured evidence
def _investigate_node(state: IncidentGraphState) -> dict[str, Any]:
    # Invoke typed investigation tool on incident fields
    evidence = inspect_incident_context(
        incident_id=state.get("incident_id", "INC-UNKNOWN"),
        dag_id=state.get("dag_id", "unknown_dag"),
        task_id=state.get("task_id", "unknown_task"),
        error_message=state.get("error_message", "No error message provided"),
    )
    # Return serialized evidence item for reducer accumulation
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
def _route_after_context(state: IncidentGraphState) -> str:
    if state.get("dataset_path"):
        return "sandbox_quality_check"
    return "synthesize_rca"


# Synthesize structured RCA report using configured LLM provider and collected evidence
def _rca_node(state: IncidentGraphState) -> dict[str, Any]:
    # Resolve configured LLM provider (mock by default)
    provider = get_llm_provider()
    # Collect evidence IDs and quality summaries from evidence_registry
    evidence_items = state.get("evidence_registry", [])
    evidence_ids = [item.get("evidence_id", "") for item in evidence_items]
    quality_summaries = [
        item.get("structured_payload")
        for item in evidence_items
        if item.get("source_type") == "quality"
    ]

    # Build prompt summarizing incident, collected evidence IDs, and quality metrics
    prompt = (
        f"Incident: {state.get('incident_id')} | DAG: {state.get('dag_id')} | "
        f"Task: {state.get('task_id')} | Failure: {state.get('failure_type')} | "
        f"Error: {state.get('error_message')} | Evidence IDs: {evidence_ids} | "
        f"Quality Findings: {quality_summaries}"
    )
    # Request schema-validated RCAReport from provider
    llm_resp = provider.generate(
        LLMRequest(
            prompt=prompt,
            system_prompt="You are a DataOps reliability RCA assistant. Return concise structured RCA grounded in evidence IDs.",
            response_schema=RCAReport,
            metadata={"incident_id": state.get("incident_id"), "agent_name": "rca_agent"},
        )
    )
    # Extract validated RCA dict or construct fallback RCAReport
    rca_dict = llm_resp.structured_output or RCAReport(
        primary_cause=state.get("failure_type", "pipeline_failure"),
        alternative_hypotheses=["Upstream data issue", "Transient execution fault"],
        confidence=0.75,
        supporting_evidence_ids=evidence_ids,
        contradicting_evidence_ids=[],
        explanation=llm_resp.content,
        recommended_next_steps=["Inspect deterministic quality findings and dry-run remediation in DuckDB"],
    ).model_dump(mode="json")

    # Return RCA results and mark workflow completed
    return {
        "root_cause": rca_dict,
        "root_cause_confidence": float(rca_dict.get("confidence", 0.0)),
        "workflow_status": "COMPLETED",
        "incident_status": "OPEN",
        "final_status": "RCA_READY",
        "current_node": "synthesize_rca",
    }


# Assemble and compile the LangGraph StateGraph with optional DuckDB quality branch
def build_graph():
    # Create graph builder bound to IncidentGraphState
    graph = StateGraph(IncidentGraphState)
    # Register workflow nodes
    graph.add_node("plan_investigation", _plan_node)
    graph.add_node("investigate_context", _investigate_node)
    graph.add_node("sandbox_quality_check", _quality_node)
    graph.add_node("synthesize_rca", _rca_node)

    # Connect start -> plan -> investigate -> conditional quality check -> rca -> end
    graph.add_edge(START, "plan_investigation")
    graph.add_edge("plan_investigation", "investigate_context")
    graph.add_conditional_edges(
        "investigate_context",
        _route_after_context,
        {
            "sandbox_quality_check": "sandbox_quality_check",
            "synthesize_rca": "synthesize_rca",
        },
    )
    graph.add_edge("sandbox_quality_check", "synthesize_rca")
    graph.add_edge("synthesize_rca", END)

    # Compile runnable graph object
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