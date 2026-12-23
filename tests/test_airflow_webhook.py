from copy import deepcopy

import pytest
from fastapi.testclient import TestClient

from dataops_ai.api import main


WEBHOOK_PATH = "/api/v1/webhooks/airflow/failure"
WEBHOOK_SECRET = "test-airflow-webhook-secret"


def _payload(**overrides):
    event = {
        "event_id": "evt-orders-run-001",
        "pipeline_id": "orders_pipeline",
        "dag_id": "orders_daily",
        "run_id": "scheduled__2026-12-15T00:00:00+00:00",
        "task_id": "validate_orders",
        "failure_type": "task_failure",
        "severity": "HIGH",
        "error_message": "Duplicate order IDs detected.",
        "occurred_at": "2026-12-15T10:30:00+05:30",
        "metadata": {
            "environment": "test",
            "attempt": 1,
        },
    }
    event.update(overrides)
    return event


class FakeWebhookStore:
    """In-memory substitute for the PostgreSQL webhook store."""

    def __init__(self):
        self.events = {}
        self.incidents = []
        self.audit_events = []
        self.evidence = []
        self.calls = []

    def initialize_schema(self):
        self.calls.append("initialize_schema")
        
    def claim_webhook_event(
        self,
        *,
        event_id,
        payload_hash,
        incident_id,
        lease_seconds=300,
    ):
        self.calls.append("claim_webhook_event")

        existing = self.events.get(event_id)

        if existing is None:
            claim_token = "claim-1"

            self.events[event_id] = {
                "payload_hash": payload_hash,
                "incident_id": incident_id,
                "status": "PROCESSING",
                "response": None,
                "claim_token": claim_token,
            }

            return {
                "claimed": True,
                "status": "PROCESSING",
                "incident_id": incident_id,
                "response": None,
                "claim_token": claim_token,
            }

        if existing["payload_hash"] != payload_hash:
            raise ValueError(
                "The event_id was already used with a different payload."
            )

        if existing["status"] == "COMPLETED":
            return {
                "claimed": False,
                "status": "COMPLETED",
                "incident_id": existing["incident_id"],
                "response": existing["response"],
            }

        if existing["status"] == "PROCESSING":
            return {
                "claimed": False,
                "status": "PROCESSING",
                "incident_id": existing["incident_id"],
                "response": None,
            }

        # Reclaim a FAILED event with a new fencing token.
        previous_token = existing.get("claim_token", "claim-0")
        token_number = int(previous_token.split("-")[-1]) + 1
        claim_token = f"claim-{token_number}"

        existing["status"] = "PROCESSING"
        existing["response"] = None
        existing["error_message"] = None
        existing["claim_token"] = claim_token

        return {
            "claimed": True,
            "status": "PROCESSING",
            "incident_id": existing["incident_id"],
            "response": None,
            "claim_token": claim_token,
        }

    def upsert_incident(self, record):
        self.calls.append("upsert_incident")
        self.incidents.append(deepcopy(record))

    def record_audit_event(self, **kwargs):
        self.calls.append("record_audit_event")

        idempotency_key = kwargs.get("idempotency_key")

        if idempotency_key is not None:
            if any(
                event.get("idempotency_key") == idempotency_key
                for event in self.audit_events
            ):
                return

        self.audit_events.append(deepcopy(kwargs))

    def upsert_incident_evidence(self, evidence):
        self.calls.append("upsert_incident_evidence")
        self.evidence.append(deepcopy(evidence))

    def complete_webhook_event(
        self,
        *,
        event_id,
        claim_token,
        response,
    ):
        self.calls.append("complete_webhook_event")

        record = self.events[event_id]

        if (
            record["status"] != "PROCESSING"
            or record.get("claim_token") != claim_token
        ):
            raise RuntimeError(
                "Webhook event claim was lost; completion was rejected."
            )

        record["status"] = "COMPLETED"
        record["response"] = deepcopy(response)

    def fail_webhook_event(
        self,
        *,
        event_id,
        claim_token,
        error_message,
    ):
        self.calls.append("fail_webhook_event")

        record = self.events[event_id]

        if (
            record["status"] == "PROCESSING"
            and record.get("claim_token") == claim_token
        ):
            record["status"] = "FAILED"
            record["error_message"] = error_message[:2000]

@pytest.fixture
def webhook_environment(monkeypatch):
    store = FakeWebhookStore()
    workflow_calls = []

    monkeypatch.setattr(
        main.settings,
        "airflow_webhook_secret",
        WEBHOOK_SECRET,
    )
    monkeypatch.setattr(
        main.settings,
        "database_url",
        "postgresql://test:test@localhost:5432/test",
    )
    monkeypatch.setattr(
        main,
        "PostgresOperationalStore",
        lambda database_url: store,
    )

    def fake_workflow(payload, thread_id):
        workflow_calls.append({
            "payload": deepcopy(payload),
            "thread_id": thread_id,
        })
        return {
            **payload,
            "incident_id": thread_id,
            "workflow_id": thread_id,
            "final_status": "AWAITING_APPROVAL",
            "approval_status": "PENDING_APPROVAL",
            "evidence_registry": [],
        }

    monkeypatch.setattr(
        main,
        "run_initial_workflow",
        fake_workflow,
    )

    monkeypatch.setattr(main, "INCIDENT_RUN_STORE", {})
    monkeypatch.setattr(
        main,
        "SERVICE_METRICS",
        {
            **main.SERVICE_METRICS,
            "incidents_analyzed_total": 0,
        },
    )

    return {
        "store": store,
        "workflow_calls": workflow_calls,
        "client": TestClient(main.app),
    }


def _post(client, payload=None, secret=WEBHOOK_SECRET):
    headers = {}
    if secret is not None:
        headers["X-Airflow-Webhook-Secret"] = secret

    return client.post(
        WEBHOOK_PATH,
        json=payload if payload is not None else _payload(),
        headers=headers,
    )


def test_valid_event_is_dispatched_and_persisted(webhook_environment):
    env = webhook_environment

    response = _post(env["client"])

    assert response.status_code == 202

    body = response.json()
    assert body["status"] == "accepted"
    assert body["event_id"] == "evt-orders-run-001"
    assert body["incident_id"].startswith("INC-AF-")
    assert body["workflow_status"] == "AWAITING_APPROVAL"
    assert body["approval_required"] is True
    assert body["latency_ms"] >= 0

    assert len(env["workflow_calls"]) == 1
    assert len(env["store"].incidents) == 2
    assert len(env["store"].audit_events) == 2

    event_record = env["store"].events["evt-orders-run-001"]
    assert event_record["status"] == "COMPLETED"
    assert event_record["response"] == body

    assert env["workflow_calls"][0]["thread_id"] == body["incident_id"]


def test_completed_duplicate_returns_original_response(webhook_environment):
    env = webhook_environment

    first = _post(env["client"])
    assert first.status_code == 202

    second = _post(env["client"])
    assert second.status_code == 200
    assert second.json() == first.json()

    assert len(env["workflow_calls"]) == 1
    assert env["store"].calls.count("complete_webhook_event") == 1


def test_active_processing_duplicate_is_not_dispatched_again(
    webhook_environment,
):
    env = webhook_environment

    first = _post(env["client"])
    assert first.status_code == 202

    event_record = env["store"].events["evt-orders-run-001"]
    event_record["status"] = "PROCESSING"

    second = _post(env["client"])

    assert second.status_code == 202
    assert second.json()["status"] == "processing"
    assert second.json()["incident_id"] == first.json()["incident_id"]

    assert len(env["workflow_calls"]) == 1


def test_reusing_event_id_with_different_payload_returns_conflict(
    webhook_environment,
):
    env = webhook_environment

    first = _post(env["client"])
    assert first.status_code == 202

    changed_payload = _payload(
        error_message="A different failure for the same event ID."
    )
    second = _post(env["client"], payload=changed_payload)

    assert second.status_code == 409
    assert len(env["workflow_calls"]) == 1


def test_missing_webhook_secret_is_rejected(webhook_environment):
    env = webhook_environment

    response = _post(env["client"], secret=None)

    assert response.status_code == 401
    assert env["store"].calls == []
    assert env["workflow_calls"] == []


def test_invalid_webhook_secret_is_rejected(webhook_environment):
    env = webhook_environment

    response = _post(
        env["client"],
        secret="incorrect-secret",
    )

    assert response.status_code == 401
    assert env["store"].calls == []
    assert env["workflow_calls"] == []


def test_invalid_event_payload_returns_validation_error(webhook_environment):
    env = webhook_environment

    invalid_payload = _payload()
    del invalid_payload["event_id"]

    response = _post(env["client"], payload=invalid_payload)

    assert response.status_code == 422
    assert env["store"].calls == []
    assert env["workflow_calls"] == []


def test_unexpected_payload_fields_are_rejected(webhook_environment):
    env = webhook_environment

    invalid_payload = _payload(unexpected_field="not allowed")

    response = _post(env["client"], payload=invalid_payload)

    assert response.status_code == 422
    assert env["store"].calls == []
    assert env["workflow_calls"] == []


def test_workflow_failure_marks_event_failed_and_returns_retryable_error(
    webhook_environment,
    monkeypatch,
):
    env = webhook_environment

    def failing_workflow(payload, thread_id):
        raise RuntimeError("Simulated workflow failure")

    monkeypatch.setattr(
        main,
        "run_initial_workflow",
        failing_workflow,
    )

    response = _post(env["client"])

    assert response.status_code == 503
    assert "can be retried" in response.json()["detail"]

    event_record = env["store"].events["evt-orders-run-001"]
    assert event_record["status"] == "FAILED"
    assert "Simulated workflow failure" in event_record["error_message"]


def test_failed_event_can_be_reclaimed(webhook_environment):
    env = webhook_environment

    first = _post(env["client"])
    assert first.status_code == 202

    event_record = env["store"].events["evt-orders-run-001"]
    event_record["status"] = "FAILED"

    retry = _post(env["client"])

    assert retry.status_code == 202
    assert retry.json()["incident_id"] == first.json()["incident_id"]
    assert len(env["workflow_calls"]) == 2
