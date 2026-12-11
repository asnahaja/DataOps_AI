# ==========================================
# SECTION 1: IMPORTS & TYPING SETUP
# ==========================================
# Import json for serializing structured metadata and payloads
import json
# Import os for reading optional DATABASE_URL override
import os
# Import Any for record dictionaries
from typing import Any

# Import psycopg for PostgreSQL operational persistence
import psycopg

# Import logger from core package
from dataops_ai.core.logging import get_logger

# Initialize module logger for PostgreSQL persistence
logger = get_logger(__name__)


# ==========================================
# SECTION 2: POSTGRESQL OPERATIONAL STORE
# ==========================================
# Manage incident, evidence, and audit tables in PostgreSQL
class PostgresOperationalStore:
    # Initialize store with explicit DSN or DATABASE_URL environment variable
    def __init__(self, database_url: str | None = None) -> None:
        # Resolve PostgreSQL connection string
        self.database_url = database_url or os.getenv("DATABASE_URL", "")

    # Verify PostgreSQL connection string is configured before connecting
    def _require_dsn(self) -> str:
        if not self.database_url:
            raise RuntimeError("DATABASE_URL is not configured for PostgresOperationalStore")
        return self.database_url

    # Create Phase 2 operational tables if they do not yet exist
    def initialize_schema(self) -> None:
        dsn = self._require_dsn()
        ddl = """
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
            incident_id TEXT NOT NULL REFERENCES incidents(incident_id) ON DELETE CASCADE,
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
        """
        with psycopg.connect(dsn) as conn:
            with conn.cursor() as cur:
                cur.execute(ddl)
            conn.commit()
        logger.info("Initialized PostgreSQL operational schema", extra={"event_type": "db_schema_init"})

    # Insert or update an incident record idempotently
    def upsert_incident(self, record: dict[str, Any]) -> None:
        dsn = self._require_dsn()
        sql = """
        INSERT INTO incidents (
            incident_id, pipeline_id, dag_id, run_id, task_id,
            failure_type, severity, status, summary
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (incident_id) DO UPDATE SET
            status = EXCLUDED.status,
            summary = EXCLUDED.summary,
            updated_at = NOW();
        """
        with psycopg.connect(dsn) as conn:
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
                    ),
                )
            conn.commit()

    # Append an immutable audit event entry for governance traceability
    def record_audit_event(
        self,
        incident_id: str,
        actor: str,
        event_type: str,
        details: dict[str, Any] | None = None,
        workflow_id: str | None = None,
    ) -> None:
        dsn = self._require_dsn()
        sql = """
        INSERT INTO audit_events (incident_id, workflow_id, actor, event_type, details)
        VALUES (%s, %s, %s, %s, %s::jsonb);
        """
        with psycopg.connect(dsn) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    sql,
                    (
                        incident_id,
                        workflow_id,
                        actor,
                        event_type,
                        json.dumps(details or {}),
                    ),
                )
            conn.commit()