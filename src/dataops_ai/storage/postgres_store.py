
# ==========================================
# SECTION 1: IMPORTS & TYPING SETUP
# ==========================================
import json
import os
from typing import Any
import uuid
import psycopg

from dataops_ai.core.logging import get_logger

logger = get_logger(__name__)


# ==========================================
# SECTION 2: POSTGRESQL OPERATIONAL STORE
# ==========================================
class PostgresOperationalStore:
    def __init__(self, database_url: str | None = None) -> None:
        self.database_url = database_url or os.getenv("DATABASE_URL", "")

    def _require_dsn(self) -> str:
        if not self.database_url:
            raise RuntimeError(
                "DATABASE_URL is not configured for PostgresOperationalStore"
            )
        return self.database_url

    # --------------------------------------
    # Schema and migrations
    # --------------------------------------
    def initialize_schema(self) -> None:
        ddl = """
        CREATE TABLE IF NOT EXISTS airflow_webhook_events (
            event_id TEXT PRIMARY KEY,
            payload_hash TEXT NOT NULL,
            incident_id TEXT NOT NULL,
            status TEXT NOT NULL CHECK (
                status IN ('PROCESSING', 'COMPLETED', 'FAILED')
            ),
            response JSONB,
            error_message TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );


        CREATE TABLE IF NOT EXISTS incidents (
            incident_id TEXT PRIMARY KEY,
            pipeline_id TEXT NOT NULL,
            dag_id TEXT NOT NULL,
            run_id TEXT NOT NULL,
            task_id TEXT NOT NULL,
            failure_type TEXT NOT NULL,
            severity TEXT NOT NULL,
            status TEXT NOT NULL,
            summary TEXT NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );

        CREATE TABLE IF NOT EXISTS incident_evidence (
            evidence_id TEXT PRIMARY KEY,
            incident_id TEXT NOT NULL
                REFERENCES incidents(incident_id) ON DELETE CASCADE,
            source_type TEXT NOT NULL,
            source_reference TEXT NOT NULL,
            evidence_type TEXT NOT NULL,
            structured_payload JSONB NOT NULL DEFAULT '{}'::jsonb,
            collected_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );

        CREATE TABLE IF NOT EXISTS audit_events (
            audit_id BIGSERIAL PRIMARY KEY,
            incident_id TEXT NOT NULL,
            workflow_id TEXT,
            actor TEXT NOT NULL,
            event_type TEXT NOT NULL,
            details JSONB NOT NULL DEFAULT '{}'::jsonb,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );

        ALTER TABLE airflow_webhook_events
            ADD COLUMN IF NOT EXISTS claim_token TEXT;

        ALTER TABLE audit_events
            ADD COLUMN IF NOT EXISTS idempotency_key TEXT;

        CREATE UNIQUE INDEX IF NOT EXISTS
            idx_audit_events_idempotency_key
        ON audit_events (idempotency_key)
        WHERE idempotency_key IS NOT NULL;

        ALTER TABLE incidents
            ADD COLUMN IF NOT EXISTS approval_status TEXT;

        CREATE TABLE IF NOT EXISTS approval_decisions (
            decision_id BIGSERIAL PRIMARY KEY,
            incident_id TEXT NOT NULL
                REFERENCES incidents(incident_id) ON DELETE CASCADE,
            plan_hash TEXT NOT NULL,
            approved BOOLEAN NOT NULL,
            operator_id TEXT NOT NULL,
            notes TEXT,
            decided_at TIMESTAMPTZ NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            CONSTRAINT uq_approval_decision_incident_plan
                UNIQUE (incident_id, plan_hash)
        );

        UPDATE incidents
        SET approval_status = CASE
            WHEN status = 'AWAITING_APPROVAL'
                THEN 'PENDING_APPROVAL'
            WHEN status = 'REMEDIATION_REJECTED'
                THEN 'REJECTED'
            WHEN status = 'REMEDIATED_IN_SANDBOX'
                THEN 'APPROVED'
            WHEN status = 'REMEDIATION_ESCALATED'
                THEN 'APPROVED_MANUAL_ONLY'
            ELSE NULL
        END
        WHERE approval_status IS NULL
            OR (
                status = 'REMEDIATION_ESCALATED'
                AND approval_status = 'APPROVED'
            );
        """

        with psycopg.connect(self._require_dsn()) as conn:
            with conn.cursor() as cur:
                cur.execute(ddl)
            conn.commit()

        logger.info(
            "Initialized PostgreSQL operational schema",
            extra={"event_type": "db_schema_init"},
        )

    # --------------------------------------
    # Incident persistence
    # --------------------------------------
    def upsert_incident(self, record: dict[str, Any]) -> None:
        sql = """
        INSERT INTO incidents (
            incident_id, pipeline_id, dag_id, run_id, task_id,
            failure_type, severity, status, summary, approval_status
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (incident_id) DO UPDATE SET
            status = EXCLUDED.status,
            summary = EXCLUDED.summary,
            approval_status = COALESCE(
                EXCLUDED.approval_status,
                incidents.approval_status
            ),
            updated_at = NOW();
        """

        with psycopg.connect(self._require_dsn()) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    sql,
                    (
                        record["incident_id"],
                        record["pipeline_id"],
                        record["dag_id"],
                        record["run_id"],
                        record["task_id"],
                        record["failure_type"],
                        record["severity"],
                        record.get("status", "OPEN"),
                        record["summary"],
                        record.get("approval_status"),
                    ),
                )
            conn.commit()

    # --------------------------------------
    # Durable HITL decision recording
    # --------------------------------------
    def get_approval_decision(
        self,
        incident_id: str,
        plan_hash: str,
    ) -> dict[str, Any] | None:
        sql = """
        SELECT
            incident_id,
            plan_hash,
            approved,
            operator_id,
            notes,
            decided_at
        FROM approval_decisions
        WHERE incident_id = %s AND plan_hash = %s;
        """

        with psycopg.connect(self._require_dsn()) as conn:
            row = conn.execute(sql, (incident_id, plan_hash)).fetchone()

        if row is None:
            return None

        return {
            "incident_id": row[0],
            "plan_hash": row[1],
            "approved": row[2],
            "operator_id": row[3],
            "notes": row[4],
            "decided_at": row[5],
        }

    def record_approval_decision(
        self,
        *,
        incident_id: str,
        plan_hash: str,
        approved: bool,
        operator_id: str,
        notes: str | None,
        decided_at: str,
        incident_record: dict[str, Any],
        workflow_id: str | None = None,
    ) -> dict[str, Any]:
        """
        Atomically ensure the incident exists, record one decision per plan,
        and append its audit event.

        An identical retry is accepted without creating another audit event.
        A conflicting decision for the same incident and plan is rejected.
        """
        insert_incident_sql = """
        INSERT INTO incidents (
            incident_id, pipeline_id, dag_id, run_id, task_id,
            failure_type, severity, status, summary, approval_status
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (incident_id) DO NOTHING;
        """

        insert_decision_sql = """
        INSERT INTO approval_decisions (
            incident_id, plan_hash, approved, operator_id, notes, decided_at
        )
        VALUES (%s, %s, %s, %s, %s, %s::timestamptz)
        ON CONFLICT (incident_id, plan_hash) DO NOTHING
        RETURNING decision_id;
        """

        select_decision_sql = """
        SELECT approved, operator_id, notes, decided_at
        FROM approval_decisions
        WHERE incident_id = %s AND plan_hash = %s;
        """

        audit_sql = """
        INSERT INTO audit_events (
            incident_id, workflow_id, actor, event_type, details
        )
        VALUES (%s, %s, %s, %s, %s::jsonb);
        """

        with psycopg.connect(self._require_dsn()) as conn:
            with conn.transaction():
                with conn.cursor() as cur:
                    cur.execute(
                        insert_incident_sql,
                        (
                            incident_record["incident_id"],
                            incident_record["pipeline_id"],
                            incident_record["dag_id"],
                            incident_record["run_id"],
                            incident_record["task_id"],
                            incident_record["failure_type"],
                            incident_record["severity"],
                            incident_record["status"],
                            incident_record["summary"],
                            incident_record.get("approval_status"),
                        ),
                    )

                    cur.execute(
                        insert_decision_sql,
                        (
                            incident_id,
                            plan_hash,
                            approved,
                            operator_id,
                            notes,
                            decided_at,
                        ),
                    )
                    inserted = cur.fetchone() is not None

                    cur.execute(
                        select_decision_sql,
                        (incident_id, plan_hash),
                    )
                    row = cur.fetchone()

                    if row is None:
                        raise RuntimeError(
                            "Approval decision could not be retrieved after insertion."
                        )

                    existing_approved, existing_operator, existing_notes, existing_time = row

                    if (
                        existing_approved != approved
                        or existing_operator != operator_id
                        or existing_notes != notes
                    ):
                        raise ValueError(
                            "A conflicting decision already exists for this incident and plan."
                        )

                    if inserted:
                        cur.execute(
                            audit_sql,
                            (
                                incident_id,
                                workflow_id,
                                operator_id,
                                "approval_decision_recorded",
                                json.dumps(
                                    {
                                        "approved": approved,
                                        "plan_hash": plan_hash,
                                        "notes": notes,
                                        "decided_at": decided_at,
                                    }
                                ),
                            ),
                        )

        return {
            "incident_id": incident_id,
            "plan_hash": plan_hash,
            "approved": existing_approved,
            "operator_id": existing_operator,
            "notes": existing_notes,
            "decided_at": existing_time,
            "inserted": inserted,
        }

    def persist_approval_outcome(
        self,
        incident_id: str,
        state: dict[str, Any],
    ) -> None:
        """
        Idempotently synchronize the final workflow status after graph resume.
        The durable decision and its audit event are recorded separately,
        before the graph is allowed to resume.
        """
        sql = """
        UPDATE incidents
        SET
            status = %s,
            approval_status = %s,
            updated_at = NOW()
        WHERE incident_id = %s;
        """

        with psycopg.connect(self._require_dsn()) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    sql,
                    (
                        state.get("final_status")
                        or state.get("incident_status", "OPEN"),
                        state.get("approval_status"),
                        incident_id,
                    ),
                )

                if cur.rowcount != 1:
                    raise RuntimeError(
                        f"Incident '{incident_id}' was not found during outcome persistence."
                    )

            conn.commit()

    # --------------------------------------
    # General audit events
    # --------------------------------------
    def record_audit_event(
        self,
        incident_id: str,
        actor: str,
        event_type: str,
        details: dict[str, Any] | None = None,
        workflow_id: str | None = None,
        idempotency_key: str | None = None,
    ) -> None:
        sql = """
        INSERT INTO audit_events (
            incident_id,
            workflow_id,
            actor,
            event_type,
            details,
            idempotency_key
        )
        VALUES (%s, %s, %s, %s, %s::jsonb, %s)
        ON CONFLICT (idempotency_key)
        WHERE idempotency_key IS NOT NULL
        DO NOTHING;
        """

        with psycopg.connect(self._require_dsn()) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    sql,
                    (
                        incident_id,
                        workflow_id,
                        actor,
                        event_type,
                        json.dumps(details or {}),
                        idempotency_key,
                    ),
                )
            conn.commit()

    # --------------------------------------
    # Evidence persistence
    # --------------------------------------
    def upsert_incident_evidence(self, evidence: dict[str, Any]) -> None:
        sql = """
        INSERT INTO incident_evidence (
            evidence_id,
            incident_id,
            source_type,
            source_reference,
            evidence_type,
            structured_payload,
            collected_at
        )
        VALUES (
            %s, %s, %s, %s, %s, %s::jsonb,
            COALESCE(%s::timestamptz, NOW())
        )
        ON CONFLICT (evidence_id) DO UPDATE SET
            source_type = EXCLUDED.source_type,
            source_reference = EXCLUDED.source_reference,
            evidence_type = EXCLUDED.evidence_type,
            structured_payload = EXCLUDED.structured_payload,
            collected_at = EXCLUDED.collected_at;
        """

        with psycopg.connect(self._require_dsn()) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    sql,
                    (
                        evidence["evidence_id"],
                        evidence["incident_id"],
                        evidence["source_type"],
                        evidence.get("source_reference", "unknown"),
                        evidence["evidence_type"],
                        json.dumps(evidence.get("structured_payload") or {}),
                        evidence.get("collected_at"),
                    ),
                )
            conn.commit()


    # --------------------------------------
    # Durable Airflow webhook idempotency
    # --------------------------------------
    
    def claim_webhook_event(
        self,
        *,
        event_id: str,
        payload_hash: str,
        incident_id: str,
        lease_seconds: int = 300,
    ) -> dict[str, Any]:
        """
        Atomically claim an Airflow event.

        Completed events are returned without redispatch.
        Active processing events are not dispatched concurrently.
        Failed or expired processing events may be retried.

        Each successful claim receives a unique fencing token.
        """

        claim_token = uuid.uuid4().hex

        with psycopg.connect(self._require_dsn()) as conn:
            with conn.transaction():
                with conn.cursor() as cur:

                    # Attempt to create a new event claim.
                    cur.execute(
                        """
                        INSERT INTO airflow_webhook_events (
                            event_id,
                            payload_hash,
                            incident_id,
                            status,
                            claim_token
                        )
                        VALUES (%s, %s, %s, 'PROCESSING', %s)
                        ON CONFLICT (event_id) DO NOTHING
                        RETURNING event_id;
                        """,
                        (
                            event_id,
                            payload_hash,
                            incident_id,
                            claim_token,
                        ),
                    )

                    inserted = cur.fetchone() is not None

                    if inserted:
                        return {
                            "claimed": True,
                            "status": "PROCESSING",
                            "incident_id": incident_id,
                            "response": None,
                            "claim_token": claim_token,
                        }

                    # Lock the existing event before inspecting its state.
                    cur.execute(
                        """
                        SELECT
                            payload_hash,
                            incident_id,
                            status,
                            response,
                            (
                                updated_at <= NOW()
                                - (%s * INTERVAL '1 second')
                            ) AS expired
                        FROM airflow_webhook_events
                        WHERE event_id = %s
                        FOR UPDATE;
                        """,
                        (lease_seconds, event_id),
                    )

                    row = cur.fetchone()

                    if row is None:
                        raise RuntimeError(
                            "Webhook event disappeared during claim."
                        )

                    (
                        existing_hash,
                        existing_incident,
                        status,
                        response,
                        expired,
                    ) = row

                    # An event ID cannot be reused for another payload.
                    if existing_hash != payload_hash:
                        raise ValueError(
                            "The event_id was already used with a different payload."
                        )

                    # Completed events must never be dispatched again.
                    if status == "COMPLETED":
                        return {
                            "claimed": False,
                            "status": status,
                            "incident_id": existing_incident,
                            "response": response,
                        }

                    # An unexpired PROCESSING event belongs to another worker.
                    if status == "PROCESSING" and not expired:
                        return {
                            "claimed": False,
                            "status": status,
                            "incident_id": existing_incident,
                            "response": None,
                        }

                    # FAILED or expired PROCESSING events can be reclaimed.
                    # Rotate the fencing token to invalidate the old worker.
                    cur.execute(
                        """
                        UPDATE airflow_webhook_events
                        SET status = 'PROCESSING',
                            claim_token = %s,
                            response = NULL,
                            error_message = NULL,
                            updated_at = NOW()
                        WHERE event_id = %s;
                        """,
                        (claim_token, event_id),
                    )

                    if cur.rowcount != 1:
                        raise RuntimeError(
                            "Webhook event could not be reclaimed."
                        )

                    return {
                        "claimed": True,
                        "status": "PROCESSING",
                        "incident_id": existing_incident,
                        "response": None,
                        "claim_token": claim_token,
                    }

    
    def complete_webhook_event(
        self,
        *,
        event_id: str,
        claim_token: str,
        response: dict[str, Any],
    ) -> None:
        """
        Complete an event only when the caller still owns its claim.
        A stale worker cannot overwrite a newer worker's result.
        """

        with psycopg.connect(self._require_dsn()) as conn:
            with conn.transaction():
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        UPDATE airflow_webhook_events
                        SET status = 'COMPLETED',
                            response = %s::jsonb,
                            error_message = NULL,
                            updated_at = NOW()
                        WHERE event_id = %s
                          AND status = 'PROCESSING'
                          AND claim_token = %s;
                        """,
                        (
                            json.dumps(response, default=str),
                            event_id,
                            claim_token,
                        ),
                    )

                    if cur.rowcount != 1:
                        raise RuntimeError(
                            "Webhook event claim was lost; completion was rejected."
                        )


    
    def fail_webhook_event(
        self,
        *,
        event_id: str,
        claim_token: str,
        error_message: str,
    ) -> None:
        """
        Mark an event failed only if the caller still owns its claim.

        Stale workers cannot mark a newer worker's event as failed.
        """

        with psycopg.connect(self._require_dsn()) as conn:
            with conn.transaction():
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        UPDATE airflow_webhook_events
                        SET status = 'FAILED',
                            error_message = %s,
                            updated_at = NOW()
                        WHERE event_id = %s
                          AND status = 'PROCESSING'
                          AND claim_token = %s;
                        """,
                        (
                            error_message[:2000],
                            event_id,
                            claim_token,
                        ),
                    )


    # --------------------------------------
    # Incident listing
    # --------------------------------------
    def list_incidents(self) -> list[dict[str, Any]]:
        sql = """
        SELECT
            incident_id,
            pipeline_id,
            dag_id,
            failure_type,
            status,
            approval_status
        FROM incidents
        ORDER BY updated_at DESC, created_at DESC;
        """

        with psycopg.connect(self._require_dsn()) as conn:
            rows = conn.execute(sql).fetchall()

        return [
            {
                "incident_id": row[0],
                "pipeline_id": row[1],
                "dag_id": row[2],
                "failure_type": row[3],
                "final_status": row[4],
                "approval_status": row[5],
            }
            for row in rows
        ]
