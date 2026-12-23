from datetime import datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field


class AirflowFailureEvent(BaseModel):
    """Validated failure notification received from an Airflow DAG task."""

    model_config = ConfigDict(extra="forbid")

    event_id: str = Field(min_length=1, max_length=200)
    pipeline_id: str = Field(min_length=1, max_length=120)
    dag_id: str = Field(min_length=1, max_length=120)
    run_id: str = Field(min_length=1, max_length=160)
    task_id: str = Field(min_length=1, max_length=160)
    failure_type: str = Field(default="task_failure", min_length=1, max_length=80)
    severity: str = Field(default="HIGH", pattern="^(LOW|MEDIUM|HIGH|CRITICAL)$")
    error_message: str = Field(min_length=1, max_length=4000)
    occurred_at: datetime | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)
