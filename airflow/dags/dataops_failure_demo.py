
"""
DataOps AI - Airflow Failure Webhook Integration Demo.

A controlled ETL-style DAG that reports task failures to
the DataOps AI FastAPI webhook.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import time

from datetime import datetime, timezone
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator


logger = logging.getLogger(__name__)


# ==========================================
# SECTION 1: WEBHOOK CONFIGURATION
# ==========================================

WEBHOOK_URL = (
    os.getenv(
        "AIRFLOW_API_URL",
        "http://host.docker.internal:8000",
    ).rstrip("/")
    + "/api/v1/webhooks/airflow/failure"
)

WEBHOOK_SECRET = os.getenv("AIRFLOW_WEBHOOK_SECRET", "")

WEBHOOK_TIMEOUT_SECONDS = 15
WEBHOOK_MAX_ATTEMPTS = 3


# ==========================================
# SECTION 2: FAILURE EVENT CONSTRUCTION
# ==========================================

def build_failure_event(context: dict) -> dict:
    """Build a stable, schema-compatible failure event."""

    task_instance = context["task_instance"]
    dag_run = context["dag_run"]

    dag_id = task_instance.dag_id
    run_id = dag_run.run_id
    task_id = task_instance.task_id

    # Stable event identity across HTTP delivery retries.
    identity = f"{dag_id}:{run_id}:{task_id}"

    event_id = hashlib.sha256(
        identity.encode("utf-8")
    ).hexdigest()

    exception = context.get("exception")

    error_message = (
        str(exception)
        if exception is not None
        else "Airflow task failed."
    )

    error_message = error_message[:4000]

    run_config = dag_run.conf or {}

    return {
        "event_id": event_id,
        "pipeline_id": run_config.get("pipeline_id", dag_id),
        "dag_id": dag_id,
        "run_id": run_id,
        "task_id": task_id,
        "failure_type": "task_failure",
        "severity": run_config.get("severity", "HIGH"),
        "error_message": error_message,
        "occurred_at": datetime.now(
            timezone.utc
        ).isoformat(),
        "metadata": {
            "try_number": task_instance.try_number,
            "log_url": task_instance.log_url,
            "hostname": task_instance.hostname,
            "operator": (
                context["task"].__class__.__name__
                if context.get("task") is not None
                else "unknown"
            ),
        },
    }


# ==========================================
# SECTION 3: WEBHOOK DELIVERY
# ==========================================

def send_failure_event(event: dict) -> None:
    """Send an authenticated webhook with bounded retries."""

    if not WEBHOOK_SECRET:
        raise RuntimeError(
            "AIRFLOW_WEBHOOK_SECRET is not configured."
        )

    payload = json.dumps(event).encode("utf-8")

    request = Request(
        WEBHOOK_URL,
        data=payload,
        headers={
            "Content-Type": "application/json",
            "X-Airflow-Webhook-Secret": WEBHOOK_SECRET,
        },
        method="POST",
    )

    for attempt in range(1, WEBHOOK_MAX_ATTEMPTS + 1):
        try:
            with urlopen(
                request,
                timeout=WEBHOOK_TIMEOUT_SECONDS,
            ) as response:
                status_code = response.status
                response_body = response.read().decode(
                    "utf-8",
                    errors="replace",
                )

            if status_code not in (200, 202):
                raise RuntimeError(
                    f"Unexpected webhook status: {status_code}"
                )

            logger.info(
                "Failure event delivered successfully: %s",
                event["event_id"],
            )

            logger.debug("Webhook response: %s", response_body)
            return

        except (HTTPError, URLError, TimeoutError, RuntimeError) as exc:
            logger.warning(
                "Webhook attempt %s/%s failed: %s",
                attempt,
                WEBHOOK_MAX_ATTEMPTS,
                exc,
            )

            if attempt == WEBHOOK_MAX_ATTEMPTS:
                raise

            time.sleep(2 ** (attempt - 1))


# ==========================================
# SECTION 4: AIRFLOW FAILURE CALLBACK
# ==========================================

def notify_dataops_ai(context: dict) -> None:
    """Airflow callback invoked when a task reaches FAILED."""

    event = build_failure_event(context)

    logger.error(
        "Reporting Airflow task failure: dag=%s task=%s",
        event["dag_id"],
        event["task_id"],
    )

    send_failure_event(event)


# ==========================================
# SECTION 5: DEMO PIPELINE TASKS
# ==========================================

def run_demo_step(step_name: str, **context) -> None:
    """
    Demonstration task.

    Set {"simulate_failure": true} in the DAG run configuration
    to deliberately fail the transform task and test the webhook.
    """

    dag_run = context.get("dag_run")
    run_config = (dag_run.conf or {}) if dag_run else {}

    logger.info("Executing pipeline step: %s", step_name)

    if (
        step_name == "transform"
        and run_config.get("simulate_failure") is True
    ):
        raise RuntimeError(
            "Simulated transformation failure for webhook testing."
        )

    logger.info("Pipeline step completed: %s", step_name)


# ==========================================
# SECTION 6: DAG DEFINITION
# ==========================================

with DAG(
    dag_id="dataops_ai_failure_demo",
    description="Demonstrates Airflow failure reporting to DataOps AI.",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "dataops-ai",
        "retries": 0,
        "on_failure_callback": notify_dataops_ai,
    },
    tags=["dataops-ai", "webhook", "integration"],
) as dag:

    extract = PythonOperator(
        task_id="extract",
        python_callable=run_demo_step,
        op_kwargs={"step_name": "extract"},
    )

    transform = PythonOperator(
        task_id="transform",
        python_callable=run_demo_step,
        op_kwargs={"step_name": "transform"},
    )

    publish = PythonOperator(
        task_id="publish",
        python_callable=run_demo_step,
        op_kwargs={"step_name": "publish"},
    )

    extract >> transform >> publish
