
from types import SimpleNamespace

from fastapi.testclient import TestClient

from dataops_ai.api import main


def _pending_state():
    return {
        "incident_id": "INC-GOV-001",
        "pipeline_id": "orders_pipeline",
        "dag_id": "orders_daily",
        "run_id": "governance-test-run",
        "task_id": "validate_orders",
        "failure_type": "duplicate_records",
        "severity": "HIGH",
        "error_message": "Duplicate order IDs",
        "final_status": "AWAITING_APPROVAL",
        "approval_status": "PENDING_APPROVAL",
        "critic_approved": True,
        "plan_hash": "a" * 64,
        "workflow_id": "INC-GOV-001",
    }


class FakeApprovalStore:
    def __init__(self, events, fail_record=False):
        self.events = events
        self.fail_record = fail_record
        self.decision = None

    def initialize_schema(self):
        self.events.append("initialize")

    def get_approval_decision(self, incident_id, plan_hash):
        self.events.append("get_decision")
        return self.decision

    def record_approval_decision(self, **kwargs):
        self.events.append("record_decision")

        if self.fail_record:
            raise RuntimeError("Simulated PostgreSQL failure")

        if self.decision is not None:
            if (
                self.decision["approved"] != kwargs["approved"]
                or self.decision["operator_id"] != kwargs["operator_id"]
                or self.decision["notes"] != kwargs["notes"]
            ):
                raise ValueError("Conflicting decision")

            return self.decision

        self.decision = {
            "incident_id": kwargs["incident_id"],
            "plan_hash": kwargs["plan_hash"],
            "approved": kwargs["approved"],
            "operator_id": kwargs["operator_id"],
            "notes": kwargs["notes"],
            "decided_at": kwargs["decided_at"],
        }
        return self.decision

    def persist_approval_outcome(self, incident_id, state):
        self.events.append("persist_outcome")


def _install_test_state(monkeypatch, store):
    state = _pending_state()
    snapshot = SimpleNamespace(
        values=state,
        next=("await_human_approval",),
    )
    events = store.events

    monkeypatch.setattr(
        main,
        "get_workflow_snapshot",
        lambda incident_id: snapshot,
    )
    monkeypatch.setattr(
        main,
        "PostgresOperationalStore",
        lambda database_url: store,
    )
    monkeypatch.setattr(main.settings, "database_url", "postgresql://test")

    def fake_resume_workflow(thread_id, decision):
        events.append("resume")

        state["approval_status"] = (
            "APPROVED" if decision["approved"] else "REJECTED"
        )
        state["approval_record"] = decision
        state["final_status"] = (
            "REMEDIATED_IN_SANDBOX"
            if decision["approved"]
            else "REMEDIATION_REJECTED"
        )

        snapshot.next = ()
        return dict(state)

    monkeypatch.setattr(main, "resume_workflow", fake_resume_workflow)

    return snapshot, state


def _approval_payload(approved=True):
    return {
        "approved": approved,
        "operator_id": "governance_test_operator",
        "notes": "Reviewed test remediation plan",
        "plan_hash": "a" * 64,
    }


def test_durable_decision_is_recorded_before_graph_resume(monkeypatch):
    events = []
    store = FakeApprovalStore(events)
    _install_test_state(monkeypatch, store)

    client = TestClient(main.app)
    response = client.post(
        "/api/v1/incidents/INC-GOV-001/remediate/approve",
        json=_approval_payload(),
    )

    assert response.status_code == 200
    assert response.json()["approval_status"] == "APPROVED"

    assert events.index("record_decision") < events.index("resume")
    assert events.index("resume") < events.index("persist_outcome")


def test_identical_retry_does_not_resume_graph_twice(monkeypatch):
    events = []
    store = FakeApprovalStore(events)
    _install_test_state(monkeypatch, store)

    client = TestClient(main.app)
    first = client.post(
        "/api/v1/incidents/INC-GOV-001/remediate/approve",
        json=_approval_payload(),
    )
    assert first.status_code == 200

    events.clear()

    retry = client.post(
        "/api/v1/incidents/INC-GOV-001/remediate/approve",
        json=_approval_payload(),
    )

    assert retry.status_code == 200
    assert retry.json()["approval_status"] == "APPROVED"
    assert "resume" not in events
    assert events.count("persist_outcome") == 1


def test_conflicting_decision_is_rejected(monkeypatch):
    events = []
    store = FakeApprovalStore(events)
    _install_test_state(monkeypatch, store)

    client = TestClient(main.app)

    first = client.post(
        "/api/v1/incidents/INC-GOV-001/remediate/approve",
        json=_approval_payload(approved=True),
    )
    assert first.status_code == 200

    events.clear()

    conflict = client.post(
        "/api/v1/incidents/INC-GOV-001/remediate/approve",
        json=_approval_payload(approved=False),
    )

    assert conflict.status_code == 409
    assert "resume" not in events


def test_persistence_failure_prevents_graph_resume(monkeypatch):
    events = []
    store = FakeApprovalStore(events, fail_record=True)
    _install_test_state(monkeypatch, store)

    client = TestClient(main.app)
    response = client.post(
        "/api/v1/incidents/INC-GOV-001/remediate/approve",
        json=_approval_payload(),
    )

    assert response.status_code == 503
    assert "resume" not in events
    assert "persist_outcome" not in events
