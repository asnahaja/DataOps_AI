SELECT
    audit_id,
    incident_id,
    workflow_id,
    actor,
    event_type,
    details,
    created_at
FROM {{ source('operational', 'audit_events') }}
