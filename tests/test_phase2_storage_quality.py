# ==========================================
# SECTION 1: IMPORTS & FIXTURE HELPERS
# ==========================================
# Import Path for temporary test workspaces
from pathlib import Path

# Import pytest for parameterized test verification
import pytest

# Import workflow runner, sandbox, quality validator, and sample dataset generator
from dataops_ai.graph.builder import run_quality_rca_workflow
from dataops_ai.storage.duckdb_sandbox import DuckDBSandbox
from dataops_ai.storage.quality_validator import DeterministicQualityValidator
from dataops_ai.storage.sample_datasets import generate_sample_datasets

# Expected baseline columns for sample orders datasets
EXPECTED_ORDER_COLS = ["order_id", "customer_id", "amount", "currency", "order_date"]


# ==========================================
# SECTION 2: DETERMINISTIC QUALITY & SANDBOX TESTS
# ==========================================
# Verify clean baseline dataset passes all deterministic quality checks
def test_clean_dataset_passes_validation(tmp_path: Path) -> None:
    datasets = generate_sample_datasets(raw_dir=tmp_path / "raw")
    sandbox = DuckDBSandbox(db_path=tmp_path / "sandbox.duckdb")
    sandbox.load_file_to_table(datasets["clean"], "orders_clean")

    validator = DeterministicQualityValidator(sandbox)
    evidence = validator.validate_table("INC-P2-CLEAN", "orders_clean", EXPECTED_ORDER_COLS)

    assert evidence.structured_payload["passed"] is True
    assert evidence.structured_payload["row_count"] == 3
    assert evidence.structured_payload["duplicate_rows"] == 0
    assert evidence.structured_payload["high_null_columns"] == {}


# Verify null_spike, duplicates, and schema_drift datasets are caught deterministically
def test_corrupted_datasets_detected_in_sandbox(tmp_path: Path) -> None:
    datasets = generate_sample_datasets(raw_dir=tmp_path / "raw")
    sandbox = DuckDBSandbox(db_path=tmp_path / "sandbox.duckdb")
    validator = DeterministicQualityValidator(sandbox)

    # Check null spike detection
    sandbox.load_file_to_table(datasets["null_spike"], "orders_nulls")
    null_ev = validator.validate_table("INC-P2-NULL", "orders_nulls", EXPECTED_ORDER_COLS)
    assert null_ev.structured_payload["passed"] is False
    assert "amount" in null_ev.structured_payload["high_null_columns"]

    # Check duplicate primary-key detection
    sandbox.load_file_to_table(datasets["duplicates"], "orders_dups")
    dup_ev = validator.validate_table("INC-P2-DUP", "orders_dups", EXPECTED_ORDER_COLS)
    assert dup_ev.structured_payload["passed"] is False
    assert dup_ev.structured_payload["duplicate_rows"] == 1

    # Check schema drift (extra column) detection
    sandbox.load_file_to_table(datasets["schema_drift"], "orders_drift")
    drift_ev = validator.validate_table("INC-P2-DRIFT", "orders_drift", EXPECTED_ORDER_COLS)
    assert drift_ev.structured_payload["passed"] is False
    assert drift_ev.structured_payload["extra_columns"] == ["promo_tag"]


# Verify pre-approved remediation templates work safely and reject unknown templates
def test_approved_remediation_templates_and_guardrails(tmp_path: Path) -> None:
    datasets = generate_sample_datasets(raw_dir=tmp_path / "raw")
    sandbox = DuckDBSandbox(db_path=tmp_path / "sandbox.duckdb")

    # Apply deduplicate_by_key template on duplicate dataset
    sandbox.load_file_to_table(datasets["duplicates"], "orders_fix_dups")
    dedup_res = sandbox.run_approved_remediation_template(
        template_name="deduplicate_by_key",
        table_name="orders_fix_dups",
        params={"key_column": "order_id"},
    )
    assert dedup_res["before_row_count"] == 3
    assert dedup_res["after_row_count"] == 2

    # Confirm unsupported templates raise ValueError
    with pytest.raises(ValueError):
        sandbox.run_approved_remediation_template(
            template_name="drop_everything",
            table_name="orders_fix_dups",
            params={},
        )


# ==========================================
# SECTION 3: END-TO-END QUALITY RCA WORKFLOW TEST
# ==========================================
# Verify LangGraph quality workflow collects context, lineage, and quality evidence
def test_quality_rca_workflow_end_to_end(tmp_path: Path) -> None:
    datasets = generate_sample_datasets(raw_dir=tmp_path / "raw")
    result = run_quality_rca_workflow(
        incident_data={
            "incident_id": "INC-P2-E2E",
            "pipeline_id": "orders_pipeline",
            "dag_id": "orders_daily",
            "run_id": "run_2026_12_11",
            "task_id": "validate_orders",
            "failure_type": "duplicate_records",
            "severity": "HIGH",
            "error_message": "Duplicate order_id rows detected",
        },
        dataset_path=datasets["duplicates"],
        table_name="orders_e2e_dups",
    )

    assert result["critic_approved"] is True
    assert result["workflow_status"] == "AWAITING_APPROVAL"
    assert result["final_status"] == "AWAITING_APPROVAL"
    assert len(result["evidence_registry"]) == 3
    assert result["evidence_registry"][2]["source_type"] == "quality"
    assert result["evidence_registry"][2]["structured_payload"]["duplicate_rows"] == 1