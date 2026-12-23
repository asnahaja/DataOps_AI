# ==========================================
# SECTION 1: IMPORTS & DEMO LOADER SETUP
# ==========================================
# Import importlib for loading scripts/run_e2e_demo.py without modifying sys.path
import importlib.util
from pathlib import Path

# Import TestClient for FastAPI observability and full API approval tests
from fastapi.testclient import TestClient
from prometheus_client.parser import text_string_to_metric_families

# Import FastAPI app
from dataops_ai.api.main import app


def _load_run_demo():
    demo_path = Path(__file__).resolve().parents[1] / "scripts" / "run_e2e_demo.py"
    spec = importlib.util.spec_from_file_location("run_e2e_demo", demo_path)
    if spec is None or spec.loader is None:
        raise ImportError(f"Cannot load demo script from {demo_path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.run_demo


# ==========================================
# SECTION 2: OBSERVABILITY & END-TO-END TESTS
# ==========================================
# Verify /metrics and /api/v1/incidents endpoints track analyzed and approved incidents
def test_metrics_and_incident_listing_endpoints() -> None:
    client = TestClient(app)

    analyze_resp = client.post(
        "/api/v1/incidents/analyze",
        json={
            "pipeline_id": "orders_pipeline",
            "dag_id": "orders_daily",
            "run_id": "run_2026_12_11",
            "task_id": "validate_orders",
            "failure_type": "schema_drift",
            "severity": "MEDIUM",
            "error_message": "Unexpected promo_tag column",
        },
    )
    assert analyze_resp.status_code == 200
    incident_id = analyze_resp.json()["incident_id"]
    assert "latency_ms" in analyze_resp.json()

    approve_resp = client.post(
        f"/api/v1/incidents/{incident_id}/remediate/approve",
        json={
            "approved": True,
            "operator_id": "lead_dataops_eng",
            "notes": "Approved manual quarantine plan",
            "plan_hash": analyze_resp.json()["plan_hash"],
        },
    )
    assert approve_resp.status_code == 200
    assert approve_resp.json()["final_status"] == "REMEDIATION_ESCALATED"

    metrics_resp = client.get("/metrics")
    assert metrics_resp.status_code == 200
    metric_values = {
        sample.name: sample.value
        for family in text_string_to_metric_families(metrics_resp.text)
        for sample in family.samples
    }
    assert metric_values["dataops_incidents_analyzed_total"] >= 1
    assert metric_values["dataops_remediations_approved_total"] >= 1

    list_resp = client.get("/api/v1/incidents")
    assert list_resp.status_code == 200
    assert any(item["incident_id"] == incident_id for item in list_resp.json())


# Verify standalone E2E demo executes cleanly offline
def test_e2e_demo_script_runs_cleanly() -> None:
    run_demo = _load_run_demo()
    summary = run_demo()
    assert summary["pending_status"] == "AWAITING_APPROVAL"
    assert summary["approved_status"] == "REMEDIATED_IN_SANDBOX"
    assert summary["evidence_count"] == 3
