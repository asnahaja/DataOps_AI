# ==========================================
# SECTION 1: IMPORTS & POLICY RULES
# ==========================================
# Import Any for structured plan and execution dictionaries
from typing import Any

# Import logger from core package
from dataops_ai.core.logging import get_logger
# Import graph state contract
from dataops_ai.graph.state import IncidentGraphState
# Import DuckDB sandbox for pre-approved dry-run templates
from dataops_ai.storage.duckdb_sandbox import DuckDBSandbox

# Initialize module logger for remediation planning and HITL gating
logger = get_logger(__name__)

# Map failure types to safe, pre-approved DuckDB remediation templates and risk tiers
APPROVED_REMEDIATION_POLICIES: dict[str, dict[str, Any]] = {
    "duplicate_records": {
        "template_name": "deduplicate_by_key",
        "risk_level": "MEDIUM",
        "requires_approval": True,
        "default_params": {"key_column": "order_id"},
    },
    "null_spike": {
        "template_name": "fill_numeric_null_with_zero",
        "risk_level": "HIGH",
        "requires_approval": True,
        "default_params": {"target_column": "amount"},
    },
}


# ==========================================
# SECTION 2: REMEDIATION PLANNER & EXECUTOR
# ==========================================
# Build a deterministic remediation plan from verified RCA and quality evidence
def build_remediation_plan_node(state: IncidentGraphState) -> dict[str, Any]:
    incident_id = state.get("incident_id", "INC-UNKNOWN")
    failure_type = state.get("failure_type", "unknown_failure")
    table_name = str(state.get("sandbox_table_name") or "orders_incident_check")

    # Reject unverified RCA before proposing remediation actions
    if state.get("critic_approved") is not True:
        return {
            "remediation_plan": None,
            "approval_status": "BLOCKED_UNVERIFIED_RCA",
            "final_status": state.get("final_status") or "NEEDS_HUMAN_REVIEW",
            "current_node": "plan_remediation",
        }

    policy = APPROVED_REMEDIATION_POLICIES.get(failure_type)
    if not policy:
        plan = {
            "incident_id": incident_id,
            "action_type": "manual_quarantine_and_investigate",
            "template_name": None,
            "target_table": table_name,
            "params": {},
            "risk_level": "HIGH",
            "requires_approval": True,
            "rationale": f"No automated template approved for failure_type '{failure_type}'; quarantine and escalate.",
        }
        return {
            "remediation_plan": plan,
            "approval_status": "PENDING_APPROVAL",
            "final_status": "AWAITING_APPROVAL",
            "current_node": "plan_remediation",
        }

    plan = {
        "incident_id": incident_id,
        "action_type": "sandbox_template_remediation",
        "template_name": policy["template_name"],
        "target_table": table_name,
        "params": dict(policy["default_params"]),
        "risk_level": policy["risk_level"],
        "requires_approval": policy["requires_approval"],
        "rationale": (
            f"Apply approved template '{policy['template_name']}' to sandbox table "
            f"'{table_name}' after human approval."
        ),
    }

    # Allow test/caller override via explicit approved_by_operator flag when requested
    if state.get("approved_by_operator") is True:
        return execute_approved_remediation(state, plan)

    logger.info(
        f"Prepared remediation plan '{plan['template_name']}' awaiting approval",
        extra={
            "event_type": "remediation_pending_approval",
            "incident_id": incident_id,
            "workflow_id": state.get("workflow_id"),
            "node_name": "plan_remediation",
        },
    )
    return {
        "remediation_plan": plan,
        "approval_status": "PENDING_APPROVAL",
        "workflow_status": "AWAITING_APPROVAL",
        "final_status": "AWAITING_APPROVAL",
        "current_node": "plan_remediation",
    }


# Execute an approved remediation plan on the local DuckDB sandbox table
def execute_approved_remediation(
    state: IncidentGraphState,
    plan: dict[str, Any],
) -> dict[str, Any]:
    template_name = plan.get("template_name")
    table_name = str(plan.get("target_table") or "orders_incident_check")
    params = dict(plan.get("params") or {})

    if not template_name:
        result = {
            "status": "ESCALATED_MANUAL",
            "message": "Manual investigation required; no automated template assigned.",
        }
        return {
            "remediation_plan": plan,
            "approval_status": "APPROVED_MANUAL_ONLY",
            "remediation_result": result,
            "workflow_status": "COMPLETED",
            "final_status": "REMEDIATION_ESCALATED",
            "current_node": "plan_remediation",
        }

    sandbox = DuckDBSandbox()
    sandbox_res = sandbox.run_approved_remediation_template(
        template_name=template_name,
        table_name=table_name,
        params=params,
    )

    logger.info(
        f"Executed approved remediation template '{template_name}' on '{table_name}'",
        extra={
            "event_type": "remediation_executed",
            "incident_id": state.get("incident_id"),
            "workflow_id": state.get("workflow_id"),
            "node_name": "plan_remediation",
        },
    )
    return {
        "remediation_plan": plan,
        "approval_status": "APPROVED",
        "remediation_result": sandbox_res,
        "workflow_status": "COMPLETED",
        "final_status": "REMEDIATED_IN_SANDBOX",
        "current_node": "plan_remediation",
    }