from uuid import uuid4

import psycopg
import pytest

from dataops_ai.core.config import settings
from dataops_ai.storage.postgres_store import PostgresOperationalStore


POSTGRES_CONFIGURED = bool(settings.database_url)


@pytest.mark.skipif(
    not POSTGRES_CONFIGURED,
    reason="PostgreSQL webhook integration requires DATABASE_URL.",
)
def test_postgres_webhook_event_lifecycle():
    store = PostgresOperationalStore(
        database_url=settings.database_url
    )

    # Unique IDs ensure this test never reuses a real project event.
    suffix = uuid4().hex
    completed_event_id = f"test-completed-{suffix}"
    failed_event_id = f"test-failed-{suffix}"

    completed_incident_id = f"TEST-INC-COMPLETE-{suffix}"
    failed_incident_id = f"TEST-INC-FAILED-{suffix}"

    payload_hash = "a" * 64
    response = {
        "status": "accepted",
        "event_id": completed_event_id,
        "incident_id": completed_incident_id,
    }

    try:
        store.initialize_schema()

        # 1. A new event must be claimed.
        first_claim = store.claim_webhook_event(
            event_id=completed_event_id,
            payload_hash=payload_hash,
            incident_id=completed_incident_id,
        )

        assert first_claim["claimed"] is True
        assert first_claim["status"] == "PROCESSING"
        assert first_claim["incident_id"] == completed_incident_id

        # 2. A second claim must not dispatch an active event again.
        duplicate_claim = store.claim_webhook_event(
            event_id=completed_event_id,
            payload_hash=payload_hash,
            incident_id=completed_incident_id,
        )

        assert duplicate_claim["claimed"] is False
        assert duplicate_claim["status"] == "PROCESSING"

        # 3. Reusing an event ID with a different payload must fail.
        with pytest.raises(ValueError, match="different payload"):
            store.claim_webhook_event(
                event_id=completed_event_id,
                payload_hash="b" * 64,
                incident_id=completed_incident_id,
            )

        # 4. Completion must persist the original response.
        store.complete_webhook_event(
            event_id=completed_event_id,
            claim_token=first_claim["claim_token"],
            response=response,
        )

        completed_retry = store.claim_webhook_event(
            event_id=completed_event_id,
            payload_hash=payload_hash,
            incident_id=completed_incident_id,
        )

        assert completed_retry["claimed"] is False
        assert completed_retry["status"] == "COMPLETED"
        assert completed_retry["response"] == response

        # 5. A failed event must be reclaimable.
        failed_claim = store.claim_webhook_event(
            event_id=failed_event_id,
            payload_hash=payload_hash,
            incident_id=failed_incident_id,
        )

        assert failed_claim["claimed"] is True

        store.fail_webhook_event(
            event_id=failed_event_id,
            claim_token=failed_claim["claim_token"],
            error_message="Integration-test simulated failure",
        )

        retry_claim = store.claim_webhook_event(
            event_id=failed_event_id,
            payload_hash=payload_hash,
            incident_id=failed_incident_id,
        )

        assert retry_claim["claimed"] is True
        assert retry_claim["status"] == "PROCESSING"
        assert retry_claim["incident_id"] == failed_incident_id

        # 6. A stale worker must not complete or fail a reclaimed event.
        assert retry_claim["claim_token"] != failed_claim["claim_token"]

        with pytest.raises(RuntimeError, match="claim was lost"):
            store.complete_webhook_event(
                event_id=failed_event_id,
                claim_token=failed_claim["claim_token"],
                response={"status": "stale"},
            )

        # A stale failure attempt must not change the current claim.
        store.fail_webhook_event(
            event_id=failed_event_id,
            claim_token=failed_claim["claim_token"],
            error_message="Stale worker failure",
        )

        # 7. Verify the durable final states directly in PostgreSQL.
        with psycopg.connect(settings.database_url) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT event_id, status, response, error_message
                    FROM airflow_webhook_events
                    WHERE event_id IN (%s, %s)
                    ORDER BY event_id;
                    """,
                    (completed_event_id, failed_event_id),
                )
                rows = cur.fetchall()

        records = {row[0]: row for row in rows}

        assert records[completed_event_id][1] == "COMPLETED"
        assert records[completed_event_id][2] == response

        assert records[failed_event_id][1] == "PROCESSING"
        assert records[failed_event_id][3] is None

    finally:
        # Delete only the two uniquely generated test event records.
        with psycopg.connect(settings.database_url) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    DELETE FROM airflow_webhook_events
                    WHERE event_id IN (%s, %s);
                    """,
                    (completed_event_id, failed_event_id),
                )
            conn.commit()
