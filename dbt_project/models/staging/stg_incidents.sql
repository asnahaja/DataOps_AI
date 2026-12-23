SELECT
    incident_id,
    pipeline_id,
    dag_id,
    run_id,
    task_id,
    failure_type,
    severity,
    status,
    approval_status,
    summary,
    created_at,
    updated_at
FROM {{ source('operational', 'incidents') }}
