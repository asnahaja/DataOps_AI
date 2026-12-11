# ==========================================
# SECTION 1: IMPORTS & TEST CLIENT SETUP
# ==========================================
# Import Path for temporary test workspaces
from pathlib import Path
# Import patch to simulate low-confidence LLM outputs for Critic loop testing
from unittest.mock import patch

# Import TestClient for FastAPI HITL approval endpoint testing
from fastapi.testclient import TestClient

# Import FastAPI app, LLMResponse, workflow runner, and sample dataset generator
from dataops_ai.api.main import app
from dataops_ai.core.llm_provider import LLMResponse
from dataops_ai.graph.builder import run_initial_workflow, run_quality_rca_workflow
from dataops_ai.storage.sample_datasets import generate_sample_datasets


# ==========================================
# SECTION 2: REMEDIATION & HITL APPROVAL TESTS
# ==========================================
# Verify workflow pauses at AWAITING_APPROVAL by default and executes when approved
def test_remediation_pauses_then_executes_with_operator_approval(tmp_path: Path) -> None:
    datasets = generate_sample_datasets(raw_dir=tmp_path / "raw")

    # Run without operator approval -> must pause at AWAITING_APPROVAL
    pending = run_quality_rca_workflow(
        incident_data={
            "incident_id": "INC-P4-WAIT",
            "pipeline_id": "orders_pipeline",
            "dag_id": "orders_daily",
            "run_id": "run_2026_12_11",
            "task_id": "validate_orders",
            "failure_type": "duplicate_records",
            "severity": "HIGH",
            "error_message": "Duplicate order_id rows detected",
        },
        dataset_path=datasets["duplicates"],
        table_name="orders_p4_wait",
    )
    assert pending["final_status"] == "AWAITING_APPROVAL"
    assert pending["approval_status"] == "PENDING_APPROVAL"
    assert pending["remediation_plan"]["template_name"] == "deduplicate_by_key"
    assert pending.get("remediation_result") is None

    # Run with approved_by_operator=True -> executes template safely in DuckDB sandbox
    approved = run_quality_rca_workflow(
        incident_data={
            "incident_id": "INC-P4-EXEC",
            "pipeline_id": "orders_pipeline",
            "dag_id": "orders_daily",
            "run_id": "run_2026_12_11",
            "task_id": "validate_orders",
            "failure_type": "duplicate_records",
            "severity": "HIGH",
            "error_message": "Duplicate order_id rows detected",
            "approved_by_operator": True,
        },
        dataset_path=datasets["duplicates"],
        table_name="orders_p4_exec",
    )
    assert approved["final_status"] == "REMEDIATED_IN_SANDBOX"
    assert approved["approval_status"] == "APPROVED"
    assert approved["remediation_result"]["before_row_count"] == 3
    assert approved["remediation_result"]["after_row_count"] == 2


# Verify null_spike remediation template fills missing numeric values in sandbox when approved
def test_null_spike_approved_remediation_in_sandbox(tmp_path: Path) -> None:
    datasets = generate_sample_datasets(raw_dir=tmp_path / "raw")
    approved = run_quality_rca_workflow(
        incident_data={
            "incident_id": "INC-P4-NULL-EXEC",
            "pipeline_id": "orders_pipeline",
            "dag_id": "orders_daily",
            "run_id": "run_2026_12_11",
            "task_id": "validate_orders",
            "failure_type": "null_spike",
            "severity": "HIGH",
            "error_message": "Null spike in amount column",
            "approved_by_operator": True,
        },
        dataset_path=datasets["null_spike"],
        table_name="orders_p4_null_exec",
    )
    assert approved["final_status"] == "REMEDIATED_IN_SANDBOX"
    assert approved["remediation_plan"]["template_name"] == "fill_numeric_null_with_zero"
    assert approved["remediation_result"]["status"] == "SANDBOX_APPLIED"


# Verify Critic retries up to max_investigation_loops and escalates weak confidence cleanly
def test_critic_bounded_retry_and_escalation_on_low_confidence() -> None:
    class LowConfidenceProvider:
        def generate(self, request):
            return LLMResponse(
                provider="low_conf_mock",
                model="mock-small",
                content="Uncertain diagnosis",
                structured_output={
                    "primary_cause": "unclear_transient_fault",
                    "alternative_hypotheses": ["Network blip"],
                    "confidence": 0.35,
                    "supporting_evidence_ids": [],
                    "contradicting_evidence_ids": [],
                    "explanation": "Insufficient signal to confirm root cause.",
                    "recommended_next_steps": ["Escalate to on-call engineer"],
                },
            )

    with patch("dataops_ai.graph.builder.get_llm_provider", return_value=LowConfidenceProvider()):
        result = run_initial_workflow(
            {
                "incident_id": "INC-P4-ESCALATE",
                "pipeline_id": "orders_pipeline",
                "dag_id": "orders_daily",
                "run_id": "run_2026_12_11",
                "task_id": "validate_orders",
                "failure_type": "unknown_anomaly",
                "severity": "CRITICAL",
                "error_message": "Intermittent timeout",
            }
        )

    assert result["critic_approved"] is False
    assert result["workflow_status"] == "ESCALATED"
    assert result["final_status"] == "NEEDS_HUMAN_REVIEW"
    assert result["investigation_loops"] == 2
    assert result.get("remediation_plan") is None


# Verify FastAPI /api/v1/incidents/{incident_id}/remediate/approve handles rejection cleanly
def test_fastapi_hitl_rejection_flow() -> None:
    client = TestClient(app)

    analyze_resp = client.post(
        "/api/v1/incidents/analyze",
        json={
            "pipeline_id": "orders_pipeline",
            "dag_id": "orders_daily",
            "run_id": "run_2026_12_11",
            "task_id": "validate_orders",
            "failure_type": "null_spike",
            "severity": "HIGH",
            "error_message": "Null spike in amount column",
        },
    )
    assert analyze_resp.status_code == 200
    created_body = analyze_resp.json()
    assert created_body["final_status"] == "AWAITING_APPROVAL"
    incident_id = created_body["incident_id"]

    reject_resp = client.post(
        f"/api/v1/incidents/{incident_id}/remediate/approve",
        json={
            "approved": False,
            "operator_id": "oncall_engineer_1",
            "notes": "Upstream backfill already scheduled",
        },
    )
    assert reject_resp.status_code == 200
    body = reject_resp.json()
    assert body["approval_status"] == "REJECTED"
    assert body["final_status"] == "REMEDIATION_REJECTED"