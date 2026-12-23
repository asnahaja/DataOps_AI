SELECT
    evidence_id,
    incident_id,
    source_type,
    source_reference,
    evidence_type,
    structured_payload,
    collected_at
FROM {{ source('operational', 'incident_evidence') }}
