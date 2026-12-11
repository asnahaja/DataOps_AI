# ==========================================
# SECTION 1: IMPORTS & LINEAGE CATALOG
# ==========================================
# Import Any for state updates and structured payloads
from typing import Any

# Import settings and logger from core package
from dataops_ai.core.config import settings
from dataops_ai.core.logging import get_logger
# Import graph state and incident schemas
from dataops_ai.graph.state import IncidentGraphState
from dataops_ai.schemas.incident import EvidenceItem

# Initialize module logger for lineage and critic nodes
logger = get_logger(__name__)

# Define deterministic DAG/table upstream dependency map for offline lineage checks
PIPELINE_LINEAGE_MAP: dict[str, dict[str, Any]] = {
    "orders_daily": {
        "upstream_dags": ["ingest_raw_orders", "crm_customer_sync"],
        "upstream_tables": ["raw.orders_events", "dim.customers"],
        "downstream_tables": ["mart.daily_revenue", "mart.finance_reconciliation"],
        "sla_minutes": 45,
    },
    "finance_etl": {
        "upstream_dags": ["orders_daily", "fx_rates_hourly"],
        "upstream_tables": ["mart.daily_revenue", "ref.fx_rates"],
        "downstream_tables": ["mart.executive_pnl"],
        "sla_minutes": 60,
    },
}


# ==========================================
# SECTION 2: LINEAGE INVESTIGATION NODE
# ==========================================
# Trace upstream/downstream dependencies for the failing DAG and record lineage evidence
def run_lineage_trace_node(state: IncidentGraphState) -> dict[str, Any]:
    incident_id = state.get("incident_id", "INC-UNKNOWN")
    dag_id = state.get("dag_id", "unknown_dag")
    lineage_info = PIPELINE_LINEAGE_MAP.get(
        dag_id,
        {
            "upstream_dags": ["unknown_upstream_source"],
            "upstream_tables": ["raw.unmapped_source"],
            "downstream_tables": ["mart.unmapped_target"],
            "sla_minutes": 30,
        },
    )

    evidence = EvidenceItem(
        evidence_id=f"EV-{incident_id}-LIN01",
        incident_id=incident_id,
        source_type="lineage",
        source_reference=f"lineage://catalog/{dag_id}",
        evidence_type="dependency_graph_trace",
        structured_payload={
            "dag_id": dag_id,
            "task_id": state.get("task_id"),
            **lineage_info,
        },
    )

    logger.info(
        f"Collected upstream lineage for DAG '{dag_id}'",
        extra={
            "event_type": "lineage_trace",
            "incident_id": incident_id,
            "workflow_id": state.get("workflow_id"),
            "node_name": "trace_lineage",
        },
    )

    return {
        "evidence_registry": [evidence.model_dump(mode="json")],
        "current_node": "trace_lineage",
    }


# ==========================================
# SECTION 3: CRITIC VERIFICATION NODE
# ==========================================
# Verify RCA citations and confidence threshold, requesting bounded re-investigation if weak
def run_critic_review_node(state: IncidentGraphState) -> dict[str, Any]:
    incident_id = state.get("incident_id", "INC-UNKNOWN")
    rca = state.get("root_cause") or {}
    evidence_items = state.get("evidence_registry", [])
    valid_ids = {item.get("evidence_id") for item in evidence_items if item.get("evidence_id")}

    cited_ids = set(rca.get("supporting_evidence_ids", []))
    confidence = float(rca.get("confidence", 0.0))
    min_conf = settings.workflow.min_rca_confidence
    loop_count = int(state.get("investigation_loops", 0))
    max_loops = settings.workflow.max_investigation_loops

    # Verify at least one valid evidence ID is cited and confidence meets threshold
    has_valid_citation = bool(cited_ids & valid_ids)
    meets_confidence = confidence >= min_conf

    if has_valid_citation and meets_confidence:
        logger.info(
            "Critic approved RCA report",
            extra={
                "event_type": "critic_approved",
                "incident_id": incident_id,
                "workflow_id": state.get("workflow_id"),
                "node_name": "critic_review",
            },
        )
        return {
            "critic_approved": True,
            "critic_feedback": "RCA grounded in verified evidence IDs and meets confidence threshold.",
            "workflow_status": "COMPLETED",
            "final_status": "RCA_VERIFIED",
            "current_node": "critic_review",
        }

    # Check whether another bounded investigation loop is permitted
    next_loop = loop_count + 1
    if next_loop <= max_loops:
        feedback = (
            f"Critic requested re-investigation (attempt {next_loop}/{max_loops}): "
            f"has_valid_citation={has_valid_citation}, confidence={confidence:.2f} < {min_conf:.2f}."
        )
        logger.warning(
            feedback,
            extra={
                "event_type": "critic_retry",
                "incident_id": incident_id,
                "workflow_id": state.get("workflow_id"),
                "node_name": "critic_review",
            },
        )
        return {
            "critic_approved": False,
            "critic_feedback": feedback,
            "investigation_loops": next_loop,
            "current_node": "critic_review",
        }

    # Escalate cleanly when bounded loop budget is exhausted
    escalation_msg = (
        f"Critic escalated incident after {loop_count} investigation loops "
        f"(confidence={confidence:.2f}, valid_citation={has_valid_citation})."
    )
    return {
        "critic_approved": False,
        "critic_feedback": escalation_msg,
        "workflow_status": "ESCALATED",
        "final_status": "NEEDS_HUMAN_REVIEW",
        "current_node": "critic_review",
    }