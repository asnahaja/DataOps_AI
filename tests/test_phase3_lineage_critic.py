# ==========================================
# SECTION 1: IMPORTS & FIXTURE HELPERS
# ==========================================
# Import Path for temporary workspace files
from pathlib import Path

# Import workflow runner and sample dataset generator
from dataops_ai.graph.builder import run_initial_workflow, run_quality_rca_workflow
from dataops_ai.storage.sample_datasets import generate_sample_datasets
from dataops_ai.graph.lineage_and_critic import (
    run_critic_review_node,
    run_lineage_trace_node,
)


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


# ==========================================
# SECTION 3: LINEAGE & CRITIC EDGE-CASE TESTS
# ==========================================

# Verify lineage evidence is not duplicated when the node runs again
def test_lineage_trace_does_not_duplicate_evidence() -> None:
    state = {
        "incident_id": "INC-P3-DUP-01",
        "dag_id": "orders_daily",
        "task_id": "transform_orders",
        "evidence_registry": [],
    }

    first_result = run_lineage_trace_node(state)

    # Simulate the state after LangGraph applies the evidence reducer
    updated_state = {
        **state,
        "evidence_registry": first_result["evidence_registry"],
    }

    second_result = run_lineage_trace_node(updated_state)

    assert len(first_result["evidence_registry"]) == 1
    assert second_result["evidence_registry"] == []
    assert (
        first_result["evidence_registry"][0]["evidence_id"]
        == "EV-INC-P3-DUP-01-LIN01"
    )


# Verify unknown DAGs do not receive fabricated lineage dependencies
def test_unknown_dag_returns_no_fabricated_lineage() -> None:
    result = run_lineage_trace_node(
        {
            "incident_id": "INC-P3-UNKNOWN-01",
            "dag_id": "unregistered_pipeline",
            "task_id": "unknown_task",
            "evidence_registry": [],
        }
    )

    lineage_payload = result["evidence_registry"][0]["structured_payload"]

    assert lineage_payload["catalog_match"] is False
    assert lineage_payload["upstream_dags"] == []
    assert lineage_payload["upstream_tables"] == []
    assert lineage_payload["downstream_tables"] == []
    assert lineage_payload["sla_minutes"] is None


# Verify Critic rejects a mixture of valid and nonexistent evidence citations
def test_critic_rejects_mixed_valid_and_invalid_citations() -> None:
    result = run_critic_review_node(
        {
            "incident_id": "INC-P3-CRITIC-INVALID",
            "evidence_registry": [
                {"evidence_id": "EV-VALID-001"},
            ],
            "root_cause": {
                "primary_cause": "Duplicate order records",
                "confidence": 0.90,
                "supporting_evidence_ids": [
                    "EV-VALID-001",
                    "EV-NONEXISTENT-999",
                ],
                "contradicting_evidence_ids": [],
            },
            "investigation_loops": 0,
        }
    )

    assert result["critic_approved"] is False
    assert "no_valid_evidence_citation" in result["critic_feedback"]


# Verify Critic rejects evidence cited as both supporting and contradicting
def test_critic_rejects_conflicting_evidence_citations() -> None:
    result = run_critic_review_node(
        {
            "incident_id": "INC-P3-CRITIC-CONFLICT",
            "evidence_registry": [
                {"evidence_id": "EV-CONFLICT-001"},
            ],
            "root_cause": {
                "primary_cause": "Duplicate order records",
                "confidence": 0.90,
                "supporting_evidence_ids": ["EV-CONFLICT-001"],
                "contradicting_evidence_ids": ["EV-CONFLICT-001"],
            },
            "investigation_loops": 0,
        }
    )

    assert result["critic_approved"] is False
    assert "conflicting_evidence_citations" in result["critic_feedback"]
