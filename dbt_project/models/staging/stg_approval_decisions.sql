SELECT
    decision_id,
    incident_id,
    plan_hash,
    approved,
    operator_id,
    notes,
    decided_at,
    created_at
FROM {{ source('operational', 'approval_decisions') }}
