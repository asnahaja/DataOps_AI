# ==========================================
# SECTION 1: IMPORTS & FIXTURE HELPERS
# ==========================================
# Import Path for temporary workspace files
from pathlib import Path

# Import workflow runner and sample dataset generator
from dataops_ai.graph.builder import run_initial_workflow, run_quality_rca_workflow
from dataops_ai.storage.sample_datasets import generate_sample_datasets


# ==========================================
# SECTION 2: LINEAGE & CRITIC VERIFICATION TESTS
# ==========================================
# Verify known DAGs receive upstream/downstream lineage evidence and Critic approval
def test_lineage_trace_and_critic_approval() -> None:
    result = run_initial_workflow(
        {
            "incident_id": "INC-P3-LIN-01",
            "pipeline_id": "orders_pipeline",
            "dag_id": "orders_daily",
            "run_id": "run_2026_12_11",
            "task_id": "transform_orders",
            "failure_type": "upstream_delay",
            "severity": "HIGH",
            "error_message": "Upstream orders events arrived late",
        }
    )

    assert result["critic_approved"] is True
    assert result["workflow_status"] == "COMPLETED"
    assert result["final_status"] == "AWAITING_APPROVAL"
    assert len(result["evidence_registry"]) == 2

    lineage_ev = result["evidence_registry"][1]
    assert lineage_ev["source_type"] == "lineage"
    assert "ingest_raw_orders" in lineage_ev["structured_payload"]["upstream_dags"]


# Verify full multi-agent run with dataset collects context, lineage, and quality evidence
def test_full_phase3_workflow_with_quality_dataset(tmp_path: Path) -> None:
    datasets = generate_sample_datasets(raw_dir=tmp_path / "raw")
    result = run_quality_rca_workflow(
        incident_data={
            "incident_id": "INC-P3-FULL-01",
            "pipeline_id": "orders_pipeline",
            "dag_id": "orders_daily",
            "run_id": "run_2026_12_11",
            "task_id": "validate_orders",
            "failure_type": "null_spike",
            "severity": "CRITICAL",
            "error_message": "Null spike on order amount",
        },
        dataset_path=datasets["null_spike"],
        table_name="orders_p3_nulls",
    )

    assert result["critic_approved"] is True
    assert result["final_status"] == "AWAITING_APPROVAL"
    assert len(result["evidence_registry"]) == 3
    source_types = {item["source_type"] for item in result["evidence_registry"]}
    assert source_types == {"pipeline", "lineage", "quality"}