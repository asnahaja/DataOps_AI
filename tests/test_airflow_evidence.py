from dataops_ai.graph import builder


def test_airflow_metadata_is_collected_as_separate_evidence(
    tmp_path,
    monkeypatch,
):
    monkeypatch.setattr(
        builder,
        "settings",
        type(
            "TestSettings",
            (),
            {
                "app": type(
                    "TestApp",
                    (),
                    {
                        "logs_dir": str(tmp_path),
                        "name": "dataops-ai",
                    },
                )(),
            },
        )(),
    )

    log_file = tmp_path / "dataops-ai.jsonl"
    log_file.write_text(
        '{"incident_id": "INC-AIRFLOW-TEST-001"}\n',
        encoding="utf-8",
    )

    evidence = builder.inspect_incident_context(
        incident_id="INC-AIRFLOW-TEST-001",
        dag_id="orders_daily",
        run_id="scheduled__2026-12-24",
        task_id="validate_orders",
        failure_type="task_failure",
        error_message="Duplicate order IDs detected.",
        occurred_at="2026-12-24T10:30:00+05:30",
        airflow_metadata={
            "try_number": 1,
            "log_url": "http://airflow.example/log",
            "hostname": "worker-01",
            "operator": "PythonOperator",
        },
    )

    assert len(evidence) == 2

    api_evidence, airflow_evidence = evidence

    assert api_evidence.source_type == "pipeline"
    assert api_evidence.evidence_type == "api_application_log_context"
    assert (
        api_evidence.structured_payload["log_scope"]
        == "dataops_api_application_logs"
    )
    assert api_evidence.structured_payload["recent_matching_log_count"] == 1

    assert airflow_evidence.source_type == "airflow"
    assert airflow_evidence.evidence_type == "task_execution_metadata"

    payload = airflow_evidence.structured_payload

    assert payload["dag_id"] == "orders_daily"
    assert payload["run_id"] == "scheduled__2026-12-24"
    assert payload["task_id"] == "validate_orders"
    assert payload["try_number"] == 1
    assert payload["hostname"] == "worker-01"
    assert payload["operator"] == "PythonOperator"
    assert payload["log_reference_available"] is True
    assert payload["log_content_status"] == "REFERENCE_ONLY"
    assert payload["log_content_retrieved"] is False


def test_non_airflow_workflow_keeps_existing_single_evidence(
    tmp_path,
    monkeypatch,
):
    monkeypatch.setattr(
        builder,
        "settings",
        type(
            "TestSettings",
            (),
            {
                "app": type(
                    "TestApp",
                    (),
                    {
                        "logs_dir": str(tmp_path),
                        "name": "dataops-ai",
                    },
                )(),
            },
        )(),
    )

    evidence = builder.inspect_incident_context(
        incident_id="INC-GENERIC-001",
        dag_id="sales_daily",
        task_id="validate_sales",
        error_message="Validation failed.",
        airflow_metadata={},
    )

    assert len(evidence) == 1
    assert evidence[0].source_type == "pipeline"
    assert (
        evidence[0].evidence_type
        == "api_application_log_context"
    )


def test_investigation_node_passes_airflow_metadata_into_evidence(
    tmp_path,
    monkeypatch,
):
    monkeypatch.setattr(
        builder,
        "settings",
        type(
            "TestSettings",
            (),
            {
                "app": type(
                    "TestApp",
                    (),
                    {
                        "logs_dir": str(tmp_path),
                        "name": "dataops-ai",
                    },
                )(),
            },
        )(),
    )

    result = builder._investigate_node(
        {
            "incident_id": "INC-AIRFLOW-TEST-002",
            "dag_id": "orders_daily",
            "run_id": "manual__2026-12-24",
            "task_id": "transform",
            "failure_type": "task_failure",
            "error_message": "Transformation failed.",
            "occurred_at": "2026-12-24T10:30:00+05:30",
            "metadata": {
                "try_number": 2,
                "log_url": "http://airflow.example/task-log",
                "hostname": "worker-02",
                "operator": "PythonOperator",
            },
        }
    )

    evidence = result["evidence_registry"]

    assert len(evidence) == 2
    assert evidence[1]["source_type"] == "airflow"
    assert evidence[1]["structured_payload"]["try_number"] == 2
    assert evidence[1]["structured_payload"]["log_content_retrieved"] is False