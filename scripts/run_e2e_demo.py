# ==========================================
# SECTION 1: IMPORTS & DEMO RUNNER
# ==========================================
# Import json for printing structured demo summary
import json

# Import workflow runner and sample dataset generator
from dataops_ai.graph.builder import run_quality_rca_workflow
from dataops_ai.storage.sample_datasets import generate_sample_datasets


# ==========================================
# SECTION 2: END-TO-END DEMO EXECUTION
# ==========================================
# Run a complete offline incident -> quality -> lineage -> Critic -> HITL demo

def run_demo() -> dict[str, object]:
    datasets = generate_sample_datasets()

    # Step 1: Analyze the incident and pause for human approval
    pending_state = run_quality_rca_workflow(
        incident_data={
            "incident_id": "INC-DEMO-2026-01",
            "pipeline_id": "orders_pipeline",
            "dag_id": "orders_daily",
            "run_id": "scheduled__2026_12_11",
            "task_id": "validate_orders",
            "failure_type": "duplicate_records",
            "severity": "HIGH",
            "error_message": "Duplicate primary key order_id=ORD-3001 detected",
        },
        dataset_path=datasets["duplicates"],
        table_name="orders_demo_dups",
    )

    # Step 2: Register the pending incident with the API
    from dataops_ai.api.main import INCIDENT_RUN_STORE, app

    INCIDENT_RUN_STORE["INC-DEMO-2026-01"] = pending_state

    # Step 3: Obtain explicit human approval through the API
    from fastapi.testclient import TestClient

    client = TestClient(app)

    approval_response = client.post(
        "/api/v1/incidents/INC-DEMO-2026-01/remediate/approve",
        json={
            "approved": True,
            "operator_id": "demo_operator",
            "notes": "Approved after reviewing the remediation plan",
            "plan_hash": pending_state["plan_hash"],
        },
    )

    if approval_response.status_code != 200:
        raise RuntimeError(
            f"Demo approval failed: {approval_response.status_code} "
            f"- {approval_response.text}"
        )

    approved_state = approval_response.json()

    return {
        "incident_id": "INC-DEMO-2026-01",
        "pending_status": pending_state["final_status"],
        "approved_status": approved_state["final_status"],
        "evidence_count": len(approved_state["evidence_registry"]),
        "remediation_result": approved_state["remediation_result"],
    }


if __name__ == "__main__":
    print(json.dumps(run_demo(), indent=2))