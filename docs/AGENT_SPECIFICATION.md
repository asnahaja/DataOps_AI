# Agent Specification (`AGENT_SPECIFICATION.md`)
**Project:** DataOps AI — Autonomous Data Infrastructure Reliability & Governance Platform  
**Version:** 1.0 | **Workspace:** `D:\Projects\DataOps-AI`  

---

## 1. Architecture Principles & Shared State

- **Parent Graph + Subgraphs:** A parent LangGraph workflow coordinates specialist investigation, root cause analysis (RCA) and recovery planning, deterministic policy/approval gating, and sandbox remediation/verification.
- **Deterministic First:** Calculations, permissions, lineage traversal (`NetworkX`), schema/quality checks (`Pandera`/`dbt`), and policy allowlists run in deterministic Python—never delegated to LLM guessing.
- **No Raw Dataset Bloat in State:** Large tables, raw logs, and artifacts stay in DuckDB, PostgreSQL, or MinIO; LangGraph state holds structured summaries, IDs, and references.

### Shared State Schema (`IncidentGraphState`)
- **Identifiers:** `incident_id`, `workflow_id`, `pipeline_id`, `dag_id`, `run_id`, `task_id`, `thread_id`
- **Incident & Status:** `incident_payload`, `failure_type`, `severity`, `incident_status`, `workflow_status`, `current_node`
- **Investigation Plan & Evidence:** `investigation_plan`, `pipeline_evidence`, `quality_evidence`, `lineage_evidence`, `observability_evidence`, `evidence_registry`
- **RCA & Planning:** `hypotheses`, `root_cause`, `root_cause_confidence`, `affected_assets`, `recovery_plan`, `risk_level`
- **Governance, Execution & Audit:** `policy_result`, `approval_status`, `approval_id`, `plan_hash`, `remediation_action`, `remediation_result`, `verification_result`, `final_status`, `agent_execution_history`, `error_history`, `created_at`, `updated_at`

---

## 2. Specialist Agents & Contracts

### Agent 1 — Incident Orchestrator / Planner (`orchestrator.py`)
- **Purpose:** Validate incoming incident payloads, assign `workflow_id`, build the investigation plan, route specialist tasks, track retries/errors, and trigger approval/recovery stages.
- **Inputs:** `incident_id`, `pipeline_id`, `dag_id`, `run_id`, `task_id`, `failure_type`, `timestamp`, `error_info`.
- **Outputs:** `investigation_plan`, agent routing directives, `workflow_status`, `final_status`.
- **Rules & Reliability:** Idempotent initialization; bounded node retries; explicit status transitions; durable checkpointing.

### Agent 2 — Pipeline Investigator (`pipeline_investigator.py`)
- **Purpose:** Inspect Airflow DAG/task execution state, task logs, historical runs, repeated failures, and upstream task failures.
- **Tools:** `get_dag_status`, `get_task_logs`, `get_task_history`.
- **Outputs:** Structured `PipelineEvidence` (`dag_state`, `task_state`, `log_excerpts`, `upstream_failures`, `evidence_ids`).

### Agent 3 — Data Quality Agent (`data_quality_agent.py`)
- **Purpose:** Detect schema drift, missing/null values, duplicates, freshness breaches, out-of-range metrics, row-count anomalies, and failed `dbt test` suites.
- **Tools:** `validate_schema`, `run_quality_checks`, `check_source_freshness`, `run_dbt_tests`.
- **Outputs:** Structured `QualityEvidence` (`schema_diffs`, `failed_checks`, `freshness_status`, `evidence_ids`).

### Agent 4 — Lineage and Impact Agent (`lineage_agent.py`)
- **Purpose:** Build a directed dependency graph via `NetworkX` from pipeline/dbt metadata, traverse upstream ancestors and downstream descendants, and rank impacted assets.
- **Tools:** `get_lineage` (deterministic `NetworkX` traversal).
- **Outputs:** Structured `LineageEvidence` (`upstream_assets`, `downstream_assets`, `impact_paths`, `severity_ranking`, `evidence_ids`).

### Agent 5 — Observability Agent (`observability_agent.py`)
- **Purpose:** Query metrics and logs across Prometheus, Loki, and OpenTelemetry to spot latency spikes, resource saturation, or infrastructure errors.
- **Tools:** `query_metrics`, `search_logs`.
- **Outputs:** Structured `ObservabilityEvidence` (`metric_anomalies`, `log_matches`, `trace_refs`, `evidence_ids`).

### Agent 6 — Root Cause Analysis Agent (`rca_agent.py`)
- **Purpose:** Synthesize collected evidence into a primary root cause, competing hypotheses, confidence score (`0.0–1.0`), supporting/contradicting `evidence_id` lists, and follow-up investigation steps if evidence is incomplete.
- **Tools:** `get_incident_history`, `retrieve_runbook`.
- **Outputs:** Structured `RCAReport` (`primary_cause`, `alternative_hypotheses`, `confidence`, `supporting_evidence_ids`, `contradicting_evidence_ids`, `explanation`, `recommended_next_steps`).
- **Guardrail:** Must never invent logs, metrics, task states, lineage edges, or uncollected `evidence_id` values.

### Agent 7 — Recovery Planning Agent (`recovery_planner.py`)
- **Purpose:** Propose safe, parameterized recovery plans from the RCA report, comparing risk levels, expected outcomes, prerequisites, validation checks, and rollback notes.
- **Tools:** `create_remediation_plan`, `retrieve_runbook`.
- **Outputs:** Structured `RemediationPlan` (`plan_id`, `action_type`, `action_parameters`, `plan_hash`, `risk_level`, `expected_result`, `validation_plan`, `rollback_notes`).

### Agent 8 — Policy and Approval Gate (`policy_agent.py` & `approval.py`)
- **Purpose:** Enforce deterministic governance via allowlists, parameter bounds, risk thresholds, and mandatory human approval before remediation execution.
- **Tools:** `request_approval`.
- **Outputs:** `PolicyDecision` (`allowed`, `risk_level`, `requires_human_approval`, `denial_reason`) and `ApprovalRecord` (`approval_id`, `plan_hash`, `decision`, `approved_by`, `decided_at`).
- **Guardrail:** LLM cannot approve its own plan or override policy rejections; pending, rejected, or stale `plan_hash` approvals never execute.

### Agent 9 — Remediation Executor (`remediation_agent.py` & `executor.py`)
- **Purpose:** Verify valid approval and `plan_hash` match, enforce idempotency keys, clone target data into an isolated DuckDB sandbox, and run only allowlisted actions.
- **Tools:** `execute_approved_action`.
- **Outputs:** `RemediationResult` (`action_id`, `execution_status`, `sandbox_target`, `before_after_stats`, `idempotency_key`).
- **Guardrail:** No arbitrary SQL execution; no unrestricted production write access.

### Agent 10 — Verification and Learning Agent (`verification_agent.py`)
- **Purpose:** Re-run quality checks and `dbt test` suites on post-remediation data, compare before/after metrics, set final incident/workflow status, and persist incident lessons.
- **Tools:** `verify_recovery`, `run_quality_checks`, `run_dbt_tests`.
- **Outputs:** `VerificationResult` (`checks_passed`, `failed_checks`, `recovery_status`, `lessons_learned`, `final_status`).

---

## 3. Routing, Interrupts, Checkpointing & Testing

- **Conditional Routing:** Route from investigation to RCA when sufficient evidence is gathered; loop back to targeted investigation if confidence is below threshold and re-check budget remains.
- **Human-in-the-Loop Interrupt:** Pause graph execution via LangGraph `interrupt()` after policy check when human approval is required; persist state in PostgreSQL and resume only upon explicit `/approve` or `/reject` action.
- **Required Test Coverage:** Unit tests (schemas, policy rules, `NetworkX` lineage, validators), agent tests (structured outputs, missing evidence, timeouts), graph tests (interrupt/resume, stale/rejected approvals, retry loops), and security tests (no arbitrary SQL, no unapproved execution).