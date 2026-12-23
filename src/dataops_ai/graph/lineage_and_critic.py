
# ==========================================
# SECTION 1: IMPORTS & LINEAGE CATALOG
# ==========================================

from math import isfinite
from typing import Any, Mapping

import networkx as nx

from dataops_ai.core.config import settings
from dataops_ai.core.logging import get_logger
from dataops_ai.graph.state import IncidentGraphState
from dataops_ai.schemas.incident import EvidenceItem

logger = get_logger(__name__)

# Retain the catalog as the source of declared relationships.
# NetworkX builds and traverses the actual directed dependency graph.
PIPELINE_LINEAGE_MAP: dict[str, dict[str, Any]] = {
    "orders_daily": {
        "upstream_dags": ["ingest_raw_orders", "crm_customer_sync"],
        "upstream_tables": ["raw.orders_events", "dim.customers"],
        "downstream_tables": [
            "mart.daily_revenue",
            "mart.finance_reconciliation",
        ],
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
# SECTION 2: NETWORKX LINEAGE GRAPH
# ==========================================

def _dag_node(dag_id: str) -> str:
    """Return a namespaced DAG node identifier."""
    return f"dag:{dag_id}"


def _table_node(table_name: str) -> str:
    """Return a namespaced table node identifier."""
    return f"table:{table_name}"


def build_lineage_graph(
    catalog: Mapping[str, Mapping[str, Any]] | None = None,
) -> nx.DiGraph:
    """
    Build a directed graph from the declared DAG/table dependencies.

    Edge direction:
        upstream DAG/table -> dependent DAG -> downstream table

    Namespaced node IDs prevent a DAG and table with the same
    display name from accidentally becoming the same graph node.
    """
    source = catalog if catalog is not None else PIPELINE_LINEAGE_MAP
    graph = nx.DiGraph()

    for dag_id, details in source.items():
        target = _dag_node(dag_id)

        graph.add_node(
            target,
            node_type="dag",
            name=dag_id,
            sla_minutes=details.get("sla_minutes"),
        )

        for upstream_dag in details.get("upstream_dags", []):
            upstream = _dag_node(str(upstream_dag))
            graph.add_node(
                upstream,
                node_type="dag",
                name=str(upstream_dag),
            )
            graph.add_edge(
                upstream,
                target,
                relationship="upstream_dag_dependency",
            )

        for upstream_table in details.get("upstream_tables", []):
            upstream = _table_node(str(upstream_table))
            graph.add_node(
                upstream,
                node_type="table",
                name=str(upstream_table),
            )
            graph.add_edge(
                upstream,
                target,
                relationship="input_table_dependency",
            )

        for downstream_table in details.get("downstream_tables", []):
            downstream = _table_node(str(downstream_table))
            graph.add_node(
                downstream,
                node_type="table",
                name=str(downstream_table),
            )
            graph.add_edge(
                target,
                downstream,
                relationship="output_table_dependency",
            )

    if not nx.is_directed_acyclic_graph(graph):
        cycle = nx.find_cycle(graph)
        raise ValueError(
            f"Pipeline lineage catalog contains a dependency cycle: {cycle}"
        )

    return graph


# Build the graph once at module initialization.
LINEAGE_GRAPH = build_lineage_graph()


def _names_by_type(
    graph: nx.DiGraph,
    node_ids: set[str] | list[str],
    node_type: str,
) -> list[str]:
    """Return sorted display names for nodes of the requested type."""
    return sorted(
        str(graph.nodes[node_id]["name"])
        for node_id in node_ids
        if node_id in graph
        and graph.nodes[node_id].get("node_type") == node_type
    )


def trace_lineage(dag_id: str) -> dict[str, Any]:
    """
    Return direct and transitive upstream/downstream lineage,
    affected assets, and shortest downstream impact paths.
    """
    target = _dag_node(dag_id)
    catalog_entry = PIPELINE_LINEAGE_MAP.get(dag_id)

    if catalog_entry is None or target not in LINEAGE_GRAPH:
        return {
            "dag_id": dag_id,
            "catalog_match": False,
            "upstream_dags": [],
            "upstream_tables": [],
            "downstream_tables": [],
            "downstream_dags": [],
            "transitive_upstream_dags": [],
            "transitive_upstream_tables": [],
            "affected_assets": [],
            "affected_asset_count": 0,
            "downstream_paths": {},
            "sla_minutes": None,
            "lineage_graph_valid": True,
        }

    ancestors = nx.ancestors(LINEAGE_GRAPH, target)
    descendants = nx.descendants(LINEAGE_GRAPH, target)

    # Preserve the direct relationships from the declared catalog.
    direct_upstream_dags = sorted(catalog_entry.get("upstream_dags", []))
    direct_upstream_tables = sorted(catalog_entry.get("upstream_tables", []))
    direct_downstream_tables = sorted(
        catalog_entry.get("downstream_tables", [])
    )

    # Derive transitive relationships from the actual graph.
    transitive_upstream_dags = _names_by_type(
        LINEAGE_GRAPH, ancestors, "dag"
    )
    transitive_upstream_tables = _names_by_type(
        LINEAGE_GRAPH, ancestors, "table"
    )

    downstream_dags = _names_by_type(
        LINEAGE_GRAPH, descendants, "dag"
    )
    downstream_tables = _names_by_type(
        LINEAGE_GRAPH, descendants, "table"
    )

    affected_assets = sorted(
        f"{LINEAGE_GRAPH.nodes[node_id]['node_type']}:"
        f"{LINEAGE_GRAPH.nodes[node_id]['name']}"
        for node_id in descendants
    )

    # Record shortest paths from the failing DAG to every affected asset.
    downstream_paths: dict[str, list[str]] = {}

    for node_id in sorted(descendants):
        path = nx.shortest_path(
            LINEAGE_GRAPH,
            source=target,
            target=node_id,
        )
        downstream_paths[str(LINEAGE_GRAPH.nodes[node_id]["name"])] = [
            str(LINEAGE_GRAPH.nodes[path_node]["name"])
            for path_node in path
        ]

    return {
        "dag_id": dag_id,
        "catalog_match": True,
        "upstream_dags": direct_upstream_dags,
        "upstream_tables": direct_upstream_tables,
        "downstream_tables": direct_downstream_tables,
        "downstream_dags": downstream_dags,
        "transitive_upstream_dags": transitive_upstream_dags,
        "transitive_upstream_tables": transitive_upstream_tables,
        "affected_assets": affected_assets,
        "affected_asset_count": len(affected_assets),
        "downstream_paths": downstream_paths,
        "sla_minutes": catalog_entry.get("sla_minutes"),
        "lineage_graph_valid": nx.is_directed_acyclic_graph(
            LINEAGE_GRAPH
        ),
    }


# ==========================================
# SECTION 3: LINEAGE INVESTIGATION NODE
# ==========================================

def run_lineage_trace_node(
    state: IncidentGraphState,
) -> dict[str, Any]:
    """Trace lineage and append one stable evidence item per incident."""
    incident_id = state.get("incident_id", "INC-UNKNOWN")
    dag_id = state.get("dag_id", "unknown_dag")
    evidence_id = f"EV-{incident_id}-LIN01"

    existing_ids = {
        item.get("evidence_id")
        for item in state.get("evidence_registry", [])
        if item.get("evidence_id")
    }

    # Prevent duplicate evidence when the graph retries investigation.
    if evidence_id in existing_ids:
        return {
            "evidence_registry": [],
            "current_node": "trace_lineage",
        }

    lineage_info = trace_lineage(dag_id)

    evidence = EvidenceItem(
        evidence_id=evidence_id,
        incident_id=incident_id,
        source_type="lineage",
        source_reference=f"lineage://networkx/{dag_id}",
        evidence_type="dependency_graph_trace",
        structured_payload={
            **lineage_info,
            "task_id": state.get("task_id"),
            "graph_node_count": LINEAGE_GRAPH.number_of_nodes(),
            "graph_edge_count": LINEAGE_GRAPH.number_of_edges(),
        },
    )

    logger.info(
        f"Collected NetworkX lineage for DAG '{dag_id}' "
        f"(catalog_match={lineage_info['catalog_match']}, "
        f"affected_assets={lineage_info['affected_asset_count']})",
        extra={
            "event_type": "lineage_trace",
            "incident_id": incident_id,
            "workflow_id": state.get("workflow_id"),
            "node_name": "trace_lineage",
        },
    )

    return {
        "evidence_registry": [evidence.model_dump(mode="json")],
        "lineage_impact": lineage_info,
        "affected_assets": lineage_info["affected_assets"],
        "current_node": "trace_lineage",
    }


# ==========================================
# SECTION 4: CRITIC VERIFICATION NODE
# ==========================================

def run_critic_review_node(
    state: IncidentGraphState,
) -> dict[str, Any]:
    """
    Verify RCA citations, citation consistency, and confidence.

    Both supporting and contradicting evidence IDs must exist in
    the collected evidence registry.
    """
    incident_id = state.get("incident_id", "INC-UNKNOWN")
    rca = state.get("root_cause") or {}
    evidence_items = state.get("evidence_registry", [])

    valid_ids = {
        item.get("evidence_id")
        for item in evidence_items
        if item.get("evidence_id")
    }

    supporting_raw = rca.get("supporting_evidence_ids", [])
    contradicting_raw = rca.get("contradicting_evidence_ids", [])

    supporting_is_list = isinstance(supporting_raw, list)
    contradicting_is_list = isinstance(contradicting_raw, list)

    supporting_ids = (
        set(supporting_raw)
        if supporting_is_list
        and all(isinstance(item, str) for item in supporting_raw)
        else set()
    )
    contradicting_ids = (
        set(contradicting_raw)
        if contradicting_is_list
        and all(isinstance(item, str) for item in contradicting_raw)
        else set()
    )

    try:
        confidence = float(rca.get("confidence", 0.0))
    except (TypeError, ValueError):
        confidence = float("nan")

    min_confidence = settings.workflow.min_rca_confidence
    loop_count = int(state.get("investigation_loops", 0))
    max_loops = settings.workflow.max_investigation_loops

    has_valid_supporting_citations = (
        supporting_is_list
        and bool(supporting_ids)
        and supporting_ids.issubset(valid_ids)
    )

    has_valid_contradicting_citations = (
        contradicting_is_list
        and all(isinstance(item, str) for item in contradicting_raw)
        and contradicting_ids.issubset(valid_ids)
    )

    has_consistent_citations = not bool(
        supporting_ids & contradicting_ids
    )

    meets_confidence = (
        isfinite(confidence)
        and 0.0 <= confidence <= 1.0
        and confidence >= min_confidence
    )

    failed_checks: list[str] = []

    if not has_valid_supporting_citations:
        failed_checks.append("no_valid_evidence_citation")

    if not has_valid_contradicting_citations:
        failed_checks.append("invalid_contradicting_evidence_citation")

    if not has_consistent_citations:
        failed_checks.append("conflicting_evidence_citations")

    if not meets_confidence:
        failed_checks.append("confidence_below_threshold")

    if not failed_checks:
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
            "critic_feedback": (
                "RCA grounded in verified supporting and contradicting "
                "evidence IDs and meets the confidence threshold."
            ),
            "workflow_status": "COMPLETED",
            "final_status": "RCA_VERIFIED",
            "current_node": "critic_review",
        }

    next_loop = loop_count + 1

    if next_loop <= max_loops:
        feedback = (
            f"Critic requested re-investigation "
            f"(attempt {next_loop}/{max_loops}): "
            f"failed_checks={failed_checks}, "
            f"confidence={confidence}, "
            f"minimum_required={min_confidence:.2f}."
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

    escalation_msg = (
        f"Critic escalated incident after {loop_count} investigation loops "
        f"(confidence={confidence}, failed_checks={failed_checks})."
    )

    logger.warning(
        escalation_msg,
        extra={
            "event_type": "critic_escalated",
            "incident_id": incident_id,
            "workflow_id": state.get("workflow_id"),
            "node_name": "critic_review",
        },
    )

    return {
        "critic_approved": False,
        "critic_feedback": escalation_msg,
        "workflow_status": "ESCALATED",
        "final_status": "NEEDS_HUMAN_REVIEW",
        "current_node": "critic_review",
    }
