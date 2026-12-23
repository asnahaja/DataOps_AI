WITH evidence_summary AS (
    SELECT
        incident_id,
        COUNT(*) AS evidence_count,
        COUNT(DISTINCT source_type) AS evidence_source_count,
        MAX(collected_at) AS latest_evidence_at
    FROM {{ ref('stg_incident_evidence') }}
    GROUP BY incident_id
),

audit_summary AS (
    SELECT
        incident_id,
        COUNT(*) AS audit_event_count,
        COUNT(DISTINCT event_type) AS audit_event_type_count,
        MAX(created_at) AS latest_audit_at
    FROM {{ ref('stg_audit_events') }}
    GROUP BY incident_id
),

approval_summary AS (
    SELECT
        incident_id,
        COUNT(*) AS approval_decision_count,
        COUNT(*) FILTER (WHERE approved = TRUE) AS approved_decision_count,
        COUNT(*) FILTER (WHERE approved = FALSE) AS rejected_decision_count,
        MAX(decided_at) AS latest_decision_at
    FROM {{ ref('stg_approval_decisions') }}
    GROUP BY incident_id
)

SELECT
    i.incident_id,
    i.pipeline_id,
    i.dag_id,
    COALESCE(e.evidence_count, 0) AS evidence_count,
    COALESCE(e.evidence_source_count, 0) AS evidence_source_count,
    e.latest_evidence_at,
    COALESCE(a.audit_event_count, 0) AS audit_event_count,
    COALESCE(a.audit_event_type_count, 0) AS audit_event_type_count,
    a.latest_audit_at,
    COALESCE(p.approval_decision_count, 0) AS approval_decision_count,
    COALESCE(p.approved_decision_count, 0) AS approved_decision_count,
    COALESCE(p.rejected_decision_count, 0) AS rejected_decision_count,
    p.latest_decision_at

FROM {{ ref('stg_incidents') }} AS i

LEFT JOIN evidence_summary AS e
    ON i.incident_id = e.incident_id

LEFT JOIN audit_summary AS a
    ON i.incident_id = a.incident_id

LEFT JOIN approval_summary AS p
    ON i.incident_id = p.incident_id
