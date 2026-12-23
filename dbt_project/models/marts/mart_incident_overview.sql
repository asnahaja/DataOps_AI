SELECT
    i.incident_id,
    i.pipeline_id,
    i.dag_id,
    i.run_id,
    i.task_id,
    i.failure_type,
    i.severity,
    i.status,
    i.approval_status,
    i.summary,

    i.created_at,
    i.updated_at,

    a.evidence_count,
    a.evidence_source_count,
    a.latest_evidence_at,

    a.audit_event_count,
    a.audit_event_type_count,
    a.latest_audit_at,

    a.approval_decision_count,
    a.approved_decision_count,
    a.rejected_decision_count,
    a.latest_decision_at,

    EXTRACT(
        EPOCH FROM (CURRENT_TIMESTAMP - i.created_at)
    ) / 60.0 AS incident_age_minutes,

    EXTRACT(
        EPOCH FROM (i.updated_at - i.created_at)
    ) / 60.0 AS incident_update_span_minutes,

    CASE
        WHEN a.approval_decision_count > 0 THEN TRUE
        ELSE FALSE
    END AS has_approval_history,

    CASE
        WHEN a.evidence_count > 0 THEN TRUE
        ELSE FALSE
    END AS has_evidence,

    CASE
        WHEN a.audit_event_count > 0 THEN TRUE
        ELSE FALSE
    END AS has_audit_history

FROM {{ ref('stg_incidents') }} AS i

LEFT JOIN {{ ref('int_incident_activity') }} AS a
    ON i.incident_id = a.incident_id