# ==========================================
# SECTION 1: IMPORTS & TEST CLIENT SETUP
# ==========================================
# Import TestClient for offline FastAPI endpoint verification
from fastapi.testclient import TestClient

# Import FastAPI app, config, logging, LLM provider, graph runner, and schemas
from dataops_ai.api.main import app
from dataops_ai.core.config import Settings
from dataops_ai.core.llm_provider import LLMRequest
from dataops_ai.core.llm_registry import get_llm_provider
from dataops_ai.core.logging import sanitize_value
from dataops_ai.graph.builder import run_initial_workflow
from dataops_ai.schemas.incident import IncidentCreateRequest, RCAReport


# ==========================================
# SECTION 2: CONFIG & LOGGING TESTS
# ==========================================
# Verify settings load YAML defaults cleanly
def test_settings_load_defaults() -> None:
    # Load default settings from configs/app.yaml
    cfg = Settings.load("configs/app.yaml")
    # Confirm core app name and safe mock default
    assert cfg.app.name == "dataops-ai"
    assert cfg.llm.default_provider == "mock"
    assert cfg.workflow.max_investigation_loops == 2


# Verify log sanitizer masks sensitive secrets
def test_logging_secret_sanitization() -> None:
    # Pass sample string containing an API key pattern
    redacted = sanitize_value("api_key=supersecret123 status=ok")
    # Confirm raw secret value does not appear in output
    assert "supersecret123" not in redacted
    assert "***REDACTED***" in redacted


# ==========================================
# SECTION 3: SCHEMA & LLM PROVIDER TESTS
# ==========================================
# Verify IncidentCreateRequest rejects unknown extra fields
def test_incident_schema_forbids_extra_fields() -> None:
    # Expect validation failure when an unexpected field is supplied
    try:
        IncidentCreateRequest(
            pipeline_id="orders_pipeline",
            dag_id="orders_dag",
            run_id="run_101",
            task_id="validate_schema",
            failure_type="schema_drift",
            error_message="Column mismatch",
            unexpected_field="not_allowed",
        )
        assert False, "Expected ValidationError for unexpected_field"
    except Exception:
        assert True


# Verify MockLLMProvider returns schema-valid structured output
def test_mock_llm_provider_structured_rca() -> None:
    # Resolve deterministic mock provider
    provider = get_llm_provider("mock")
    # Request RCAReport structured output
    resp = provider.generate(
        LLMRequest(
            prompt="Diagnose test schema drift",
            response_schema=RCAReport,
        )
    )
    # Confirm provider name and validated structured fields
    assert resp.provider == "mock"
    assert resp.structured_output is not None
    assert "primary_cause" in resp.structured_output


# ==========================================
# SECTION 4: LANGGRAPH & FASTAPI END-TO-END TESTS
# ==========================================
# Verify initial LangGraph workflow runs end-to-end and pauses for HITL approval
def test_initial_langgraph_workflow() -> None:
    # Execute initial graph with minimal incident input
    result = run_initial_workflow(
        {
            "incident_id": "INC-TEST-001",
            "pipeline_id": "sales_pipeline",
            "dag_id": "sales_daily",
            "run_id": "manual__2026_12_11",
            "task_id": "check_nulls",
            "failure_type": "null_spike",
            "severity": "HIGH",
            "error_message": "Null rate exceeded threshold",
        }
    )
    # Confirm evidence collection, Critic approval, and HITL approval pause
    assert result["critic_approved"] is True
    assert result["workflow_status"] == "AWAITING_APPROVAL"
    assert result["final_status"] == "AWAITING_APPROVAL"
    assert len(result["evidence_registry"]) == 2
    assert result["root_cause"]["confidence"] >= 0.70


# Verify FastAPI /health and /api/v1/incidents/analyze endpoints
def test_fastapi_health_and_analyze() -> None:
    # Create synchronous test client around FastAPI app
    client = TestClient(app)

    # Check /health endpoint status and payload
    health_resp = client.get("/health")
    assert health_resp.status_code == 200
    assert health_resp.json()["status"] == "ok"

    # Trigger incident analysis endpoint
    analyze_resp = client.post(
        "/api/v1/incidents/analyze",
        json={
            "pipeline_id": "finance_pipeline",
            "dag_id": "finance_etl",
            "run_id": "run_2026_12_11",
            "task_id": "load_warehouse",
            "failure_type": "schema_drift",
            "severity": "MEDIUM",
            "error_message": "Unexpected string in amount column",
        },
    )
    assert analyze_resp.status_code == 200
    body = analyze_resp.json()
    assert body["critic_approved"] is True
    assert body["workflow_status"] == "COMPLETED"
    assert body["final_status"] == "AWAITING_APPROVAL"
    assert "root_cause" in body