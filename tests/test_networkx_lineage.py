
import pytest

from dataops_ai.graph.lineage_and_critic import (
    LINEAGE_GRAPH,
    build_lineage_graph,
    run_critic_review_node,
    run_lineage_trace_node,
    trace_lineage,
)


def test_lineage_graph_is_directed_and_acyclic():
    assert LINEAGE_GRAPH.is_directed()
    assert len(LINEAGE_GRAPH.nodes) > 0
    assert len(LINEAGE_GRAPH.edges) > 0

    import networkx as nx

    assert nx.is_directed_acyclic_graph(LINEAGE_GRAPH)


def test_orders_daily_direct_dependencies():
    result = trace_lineage("orders_daily")

    assert result["catalog_match"] is True
    assert result["upstream_dags"] == [
        "crm_customer_sync",
        "ingest_raw_orders",
    ]
    assert result["upstream_tables"] == [
        "dim.customers",
        "raw.orders_events",
    ]
    assert "mart.daily_revenue" in result["downstream_tables"]
    assert result["sla_minutes"] == 45

def test_orders_daily_transitive_impact_includes_finance_etl():
    result = trace_lineage("orders_daily")

    assert "finance_etl" in result["downstream_dags"]
    assert "dag:finance_etl" in result["affected_assets"]
    assert "table:mart.executive_pnl" in result["affected_assets"]
    assert "mart.executive_pnl" in result["downstream_paths"]
    assert result["affected_asset_count"] > 0


def test_finance_etl_includes_transitive_upstream_dependencies():
    result = trace_lineage("finance_etl")

    assert result["catalog_match"] is True
    assert "orders_daily" in result["upstream_dags"]
    assert "ingest_raw_orders" in result["transitive_upstream_dags"]
    assert "crm_customer_sync" in result["transitive_upstream_dags"]
    assert "raw.orders_events" in result["transitive_upstream_tables"]
    assert "mart.executive_pnl" in result["downstream_tables"]


def test_unknown_dag_returns_empty_trace_without_inventing_edges():
    result = trace_lineage("unknown_pipeline")

    assert result["catalog_match"] is False
    assert result["upstream_dags"] == []
    assert result["upstream_tables"] == []
    assert result["downstream_tables"] == []
    assert result["affected_assets"] == []
    assert result["sla_minutes"] is None


def test_lineage_node_appends_structured_evidence():
    state = {
        "incident_id": "INC-NX-001",
        "dag_id": "orders_daily",
        "task_id": "aggregate_orders",
        "evidence_registry": [],
    }

    result = run_lineage_trace_node(state)

    assert len(result["evidence_registry"]) == 1
    evidence = result["evidence_registry"][0]

    assert evidence["evidence_id"] == "EV-INC-NX-001-LIN01"
    assert evidence["source_type"] == "lineage"
    assert evidence["structured_payload"]["catalog_match"] is True
    assert result["lineage_impact"]["affected_asset_count"] > 0
    assert result["affected_assets"]


def test_lineage_node_does_not_duplicate_evidence_on_retry():
    evidence = {
        "evidence_id": "EV-INC-NX-002-LIN01",
        "source_type": "lineage",
    }

    result = run_lineage_trace_node(
        {
            "incident_id": "INC-NX-002",
            "dag_id": "orders_daily",
            "evidence_registry": [evidence],
        }
    )

    assert result["evidence_registry"] == []


def test_lineage_graph_rejects_dependency_cycles():
    cyclic_catalog = {
        "pipeline_a": {
            "upstream_dags": ["pipeline_b"],
            "upstream_tables": [],
            "downstream_tables": [],
        },
        "pipeline_b": {
            "upstream_dags": ["pipeline_a"],
            "upstream_tables": [],
            "downstream_tables": [],
        },
    }

    with pytest.raises(ValueError, match="dependency cycle"):
        build_lineage_graph(cyclic_catalog)


def test_critic_rejects_unknown_contradicting_evidence():
    result = run_critic_review_node(
        {
            "incident_id": "INC-NX-003",
            "evidence_registry": [
                {"evidence_id": "EV-001"},
            ],
            "root_cause": {
                "confidence": 0.95,
                "supporting_evidence_ids": ["EV-001"],
                "contradicting_evidence_ids": ["EV-NOT-COLLECTED"],
            },
            "investigation_loops": 0,
        }
    )

    assert result["critic_approved"] is False
    assert "invalid_contradicting_evidence_citation" in (
        result["critic_feedback"]
    )


def test_critic_approves_valid_non_conflicting_citations():
    result = run_critic_review_node(
        {
            "incident_id": "INC-NX-004",
            "evidence_registry": [
                {"evidence_id": "EV-001"},
                {"evidence_id": "EV-002"},
            ],
            "root_cause": {
                "confidence": 0.95,
                "supporting_evidence_ids": ["EV-001"],
                "contradicting_evidence_ids": ["EV-002"],
            },
            "investigation_loops": 0,
        }
    )

    assert result["critic_approved"] is True
    assert result["final_status"] == "RCA_VERIFIED"


def test_critic_rejects_same_evidence_as_supporting_and_contradicting():
    result = run_critic_review_node(
        {
            "incident_id": "INC-NX-005",
            "evidence_registry": [
                {"evidence_id": "EV-001"},
            ],
            "root_cause": {
                "confidence": 0.95,
                "supporting_evidence_ids": ["EV-001"],
                "contradicting_evidence_ids": ["EV-001"],
            },
            "investigation_loops": 0,
        }
    )

    assert result["critic_approved"] is False
    assert "conflicting_evidence_citations" in (
        result["critic_feedback"]
    )
