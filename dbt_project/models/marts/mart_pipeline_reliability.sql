SELECT
    pipeline_id,
    dag_id,

    COUNT(*) AS total_incidents,

    COUNT(*) FILTER (
        WHERE LOWER(severity) = 'critical'
    ) AS critical_incidents,

    COUNT(*) FILTER (
        WHERE LOWER(severity) = 'high'
    ) AS high_severity_incidents,

    COUNT(*) FILTER (
        WHERE LOWER(severity) = 'medium'
    ) AS medium_severity_incidents,

    COUNT(*) FILTER (
        WHERE LOWER(severity) = 'low'
    ) AS low_severity_incidents,

    COUNT(DISTINCT failure_type) AS distinct_failure_types,

    COUNT(*) FILTER (
        WHERE evidence_count > 0
    ) AS incidents_with_evidence,

    COUNT(*) FILTER (
        WHERE approval_decision_count > 0
    ) AS incidents_with_approval_history,

    COUNT(*) FILTER (
        WHERE rejected_decision_count > 0
    ) AS incidents_with_rejected_decisions,

    AVG(incident_age_minutes) AS average_incident_age_minutes,

    AVG(incident_update_span_minutes) AS average_incident_update_span_minutes,

    MAX(updated_at) AS latest_incident_update

FROM {{ ref('mart_incident_overview') }}

GROUP BY
    pipeline_id,
    dag_id