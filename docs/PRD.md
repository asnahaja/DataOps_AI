# Product Requirements Document (PRD)
**Project Name:** DataOps AI — Autonomous Data Infrastructure Reliability & Governance Platform  
**Document Version:** 1.0  
**Status:** Draft for Review  
**Last Updated:** December 2026  
**Target Workspace:** `D:\Projects\DataOps-AI`  

---

## 1. Problem Statement & Motivation

### 1.1 The Problem
Modern data platforms rely on complex, multi-stage pipelines (ingestion, orchestration, SQL transformations, and quality gates). When a pipeline fails—due to upstream schema drift, missing partitions, duplicate records, volume anomalies, or resource exhaustion—data engineers face a high-friction manual triage workflow:
1. **Fragmented Context:** Logs live in Airflow, transformation models in dbt, metrics in Prometheus, schemas in warehouse metadata, and lineage across disparate DAGs.
2. **Slow Mean Time to Resolution (MTTR):** Engineers spend significant time manually correlating logs, tracing downstream blast radius, and determining whether a failure is transient or structural.
3. **Unsafe Automation:** Naive AI agents given raw database credentials or unrestricted SQL execution rights pose unacceptable risks of data corruption, silent data loss, or compliance violations.

### 1.2 Motivation
Existing portfolio solutions often stop at single-agent chatbots, static RAG over documentation, or unverified SQL generation. **DataOps AI** demonstrates an enterprise-grade, multi-agent engineering architecture where autonomous agents investigate real infrastructure failures using structured evidence, quantify downstream lineage impact, propose deterministic recovery plans, enforce strict policy guardrails, require human-in-the-loop (HITL) approval, and validate recovery inside an isolated sandbox before closing an incident.

---

## 2. Objectives

1. **Automated Multi-Modal Incident Investigation:** Orchestrate specialist LangGraph agents to collect pipeline execution logs, data-quality validation failures, infrastructure telemetry, and deterministic lineage subgraphs upon failure detection.
2. **Evidence-Grounded Root Cause Analysis (RCA):** Generate structured, falsifiable RCA reports with confidence scores, competing hypotheses, and explicit links to collected evidence IDs—eliminating hallucinated telemetry.
3. **Deterministic Policy & Safety Governance:** Enforce non-bypassable Python policy checks, action allowlists, parameter validation, and persistent LangGraph human-approval interrupts prior to any state-mutating action.
4. **Isolated Sandbox Remediation & Verification:** Execute approved recovery actions (e.g., deduplication, schema casting, partition backfill) exclusively inside isolated DuckDB sandboxes, followed by automated post-remediation quality and dbt verification.
5. **Reproducible Benchmarking & Evaluation:** Evaluate the multi-agent architecture against rule-based and single-agent baselines across 30–50 reproducible fault-injection scenarios.
6. **Zero-Cost Local-First Portability:** Run reliably within a 16 GB RAM / 6 GB VRAM local workstation footprint using staged Docker Compose profiles, Ollama local models, and deterministic mock modes alongside optional free-tier cloud LLM providers.

---

## 3. Target Users & Personas

| Persona | Role | Primary Pain Points | Goals in DataOps AI |
| :--- | :--- | :--- | :--- |
| **Data Platform / Reliability Engineer (Primary)** | On-call engineer responsible for Airflow, dbt, and warehouse SLAs. | Alert fatigue, manual log scraping across tools, fear of downstream dashboard corruption during hotfixes. | Receive pre-investigated incidents with exact root cause, downstream impact list, and a verified sandbox fix ready for 1-click approval. |
| **Analytics Engineer** | Owner of dbt models, data quality contracts, and business marts. | Upstream source teams changing schemas without notice; silent null spikes breaking BI reports. | Quickly see which marts and dashboards are impacted by an upstream failure and validate that a proposed fix passes all dbt tests. |
| **Data Governance / Security Lead** | Enforces access controls, auditability, and change management. | Autonomous AI agents executing unreviewed DDL/DML statements or leaking sensitive data into LLM prompts. | Guarantee 100% policy enforcement, human sign-off on every remediation, sanitized logs, and immutable audit trails. |

---

## 4. Core Use Cases & User Journeys

### 4.1 Primary Use Cases
- **UC-01: Automated Failure Ingestion & Triage:** Airflow task fails -> failure callback triggers FastAPI webhook -> PostgreSQL incident created -> LangGraph workflow initiated automatically.
- **UC-02: Parallel Evidence Gathering:** Specialist agents concurrently inspect Airflow task logs, Pandera/dbt validation errors, Prometheus/Loki telemetry, and NetworkX lineage dependencies.
- **UC-03: Evidence-Backed RCA & Recovery Planning:** RCA Agent synthesizes findings into a primary diagnosis; Recovery Planner generates a parameterized, reversible remediation plan.
- **UC-04: Policy Gate & Human Approval Interrupt:** Deterministic Policy Agent validates the plan against allowlists; LangGraph checkpoints state and pauses execution; Operator reviews evidence and approves/rejects via the Next.js UI.
- **UC-05: Isolated Sandbox Execution & Verification:** Remediation Executor runs the approved fix on a DuckDB sandbox copy; Verification Agent reruns Pandera/dbt checks; incident closes with full audit log.
- **UC-06: Fault-Injection Benchmarking:** Engineer runs the benchmark suite to compare RCA accuracy, latency, token usage, and safety compliance across multi-agent, single-agent, and rule-based baselines.

### 4.2 End-to-End User Journey (On-Call Triage)
1. **Detection:** The `orders_daily_etl` Airflow DAG fails during `validate_orders_schema` due to an unexpected column type change (`amount` cast as string with currency symbols).
2. **Notification & Investigation:** FastAPI receives the webhook, creates `INC-2026-0042`, and triggers LangGraph. Within seconds, specialist agents collect the Pandera schema diff, the Airflow stack trace, and the NetworkX lineage graph showing 4 downstream marts (`revenue_summary`, `customer_metrics`, etc.) at risk.
3. **Review:** The engineer opens the Next.js Incident Detail page. They inspect the RCA ("Upstream schema drift in `orders_raw.amount` — 94% confidence"), review the evidence IDs, and examine the proposed remediation (`cast_and_clean_currency_column` in DuckDB sandbox).
4. **Approval:** The engineer clicks **Approve Remediation**. FastAPI records the approval signature and resumes the persisted LangGraph checkpoint.
5. **Execution & Closure:** The Remediation Executor applies the fix in DuckDB, the Verification Agent confirms all Pandera rules and `dbt test` suites pass, and the incident transitions to `RESOLVED` with an immutable audit timeline.

---

## 5. Scope Definition: MVP vs. Final Advanced Release

To maintain disciplined engineering progress within hardware constraints, delivery is divided into two clear milestones:

| Capability Area | Release 1: Working MVP (Phases 1–4) | Release 2: Complete Flagship Platform (Phases 5–10) |
| :--- | :--- | :--- |
| **Orchestration & Agents** | Core LangGraph parent workflow, typed shared state, 10 specialist agent roles, conditional routing, SQLite/PostgreSQL durable checkpointing. | Full subgraph modularization, cyclic re-investigation loops when evidence confidence is low, MCP standardized tool wrappers. |
| **LLM Architecture** | Unified `LLMProvider` abstraction supporting **Deterministic Mock Mode** and **Local Ollama** (`Qwen 2.5 3B` / `Llama 3.1 8B`). | Addition of cloud LLM provider (Groq/Gemini free tier) with rate-limit fallback, token/cost telemetry, and cross-model evaluation. |
| **Data Pipelines & Quality** | Local Python ingestion scripts, DuckDB analytical database, dbt Core models/tests, Pandera schema/quality contracts, NetworkX lineage. | Full Apache Airflow containerized orchestration with automated `on_failure_callback` webhooks and scheduled DAG runs. |
| **Governance & Remediation** | Deterministic policy allowlists, risk classification, LangGraph `interrupt()` approval gate, DuckDB sandbox execution, post-fix verification. | Role-based approval enforcement, stale-plan invalidation, idempotency keys, MinIO diagnostic artifact snapshots. |
| **Backend & Frontend** | FastAPI REST endpoints (`/health`, `/incidents`, `/approve`, `/reject`, `/workflows`) with OpenAPI docs. | Full Next.js + React + TypeScript operational dashboard (Overview, Incident Detail, Lineage Graph, Approval UI, Evaluation View). |
| **Observability & Infra** | Structured JSON logging, local Docker Compose (`dev` profile) for PostgreSQL and API. | Prometheus metrics, Loki log aggregation, Grafana dashboards, OpenTelemetry tracing, local `kind` Kubernetes + Helm + Terraform + GitHub Actions CI. |
| **Evaluation** | Unit, graph, API, and security test suites (`pytest`) running in Mock Mode. | 30–50 fault-injection benchmark scenarios comparing Rule-Based vs. Single-Agent vs. Multi-Agent systems. |

### 5.1 Explicit Non-Scope
- Direct execution of unvalidated, LLM-generated arbitrary SQL against production databases.
- Mandatory paid cloud services (AWS EKS, managed RDS, paid LLM APIs, paid Grafana Cloud).
- Multi-tenant enterprise SaaS billing or external SSO/OAuth providers.
- Training or fine-tuning custom foundation models from scratch.

---

## 6. Functional Requirements

### 6.1 Incident Intake & Workflow Orchestration
- **FR-01:** System shall accept structured failure events via `POST /api/v1/incidents` and `POST /api/v1/webhooks/airflow`.
- **FR-02:** Webhook intake shall enforce idempotency using `(dag_id, run_id, task_id)` keys so duplicate callbacks do not spawn duplicate incidents.
- **FR-03:** LangGraph shall maintain a typed shared state persisted to PostgreSQL checkpoints, surviving process restarts.

### 6.2 Multi-Agent Investigation & Lineage
- **FR-04:** Pipeline Investigator shall retrieve DAG status, task logs, and historical run outcomes via typed Python tools.
- **FR-05:** Data Quality Agent shall execute Pandera schema checks, null/duplicate thresholds, freshness checks, and `dbt test` validations.
- **FR-06:** Lineage Agent shall compute upstream ancestors and downstream impacted assets deterministically using NetworkX over dbt/pipeline metadata (no LLM graph guessing).
- **FR-07:** Observability Agent shall query Prometheus metrics and Loki logs for latency spikes, memory pressure, or infrastructure errors.
- **FR-08:** RCA Agent shall produce a structured Pydantic diagnosis citing specific `evidence_id` references, confidence score (0.0–1.0), and alternative hypotheses.

### 6.3 Safety Policy, Human Approval & Sandbox Remediation
- **FR-09:** Recovery Planner shall map diagnosed root causes to parameterized recovery actions defined in `configs/policies.yaml`.
- **FR-10:** Policy Agent shall deterministically validate action types against an explicit allowlist, check parameter bounds, assign risk levels (`LOW`, `MEDIUM`, `HIGH`), and block any disallowed action.
- **FR-11:** Workflow execution shall pause at a durable LangGraph interrupt prior to remediation until an authorized human submits an `approve` or `reject` decision via API/UI.
- **FR-12:** Remediation Executor shall verify approval validity, check idempotency keys, clone target data into an isolated DuckDB sandbox, and execute only allowlisted transformations.
- **FR-13:** Verification Agent shall re-run Pandera quality rules and dbt tests against the remediated sandbox dataset and record pass/fail outcomes before closing the incident.

### 6.4 Frontend, Observability & Benchmarking
- **FR-14:** Next.js dashboard shall display incident queues, collected evidence, lineage impact paths, RCA confidence, and interactive approval controls.
- **FR-15:** System shall expose Prometheus metrics and OpenTelemetry traces across FastAPI endpoints, LangGraph nodes, and tool executions.
- **FR-16:** Benchmark runner shall inject 8 categories of deterministic faults (schema drift, missing data, duplicates, delayed ingestion, volume anomaly, transformation failure, upstream outage, resource pressure) and compute comparative accuracy/safety metrics.

---

## 7. Non-Functional Requirements

| Category | Requirement | Target / Constraint |
| :--- | :--- | :--- |
| **Hardware & Memory** | Must operate smoothly on host workstation (16 GB RAM, RTX 3050 6 GB VRAM) without swapping or OOM crashes. | Modular Docker Compose profiles (`dev`, `data-pipeline`, `observability`, `frontend`); never run full Airflow + `kind` simultaneously without RAM validation. |
| **Storage Discipline** | Keep OS drive (`C:`) free of heavy artifacts. | All source code, `.venv`, Docker WSL images, Ollama models, and datasets reside exclusively on `D:`. |
| **Performance (Mock/Local)** | Fast deterministic testing and responsive local inference. | Mock workflow end-to-end execution `< 2s`; Local Ollama RCA step `< 30s` on RTX 3050; API read endpoints `< 200ms`. |
| **Reliability** | Zero lost state during human-approval pauses or worker restarts. | Durable PostgreSQL LangGraph checkpointer; idempotent tool executions; configurable timeouts and retries on external LLM calls. |
| **Auditability** | Complete traceability of every automated and human action. | Every state transition, evidence collection, policy decision, human approval, and remediation execution logged in PostgreSQL `audit_events`. |
| **Cost** | Zero mandatory monetary expenditure. | 100% open-source stack; full functionality verifiable offline via Deterministic Mock Mode and local Ollama. |

---

## 8. Security Requirements

1. **Zero Unrestricted SQL:** No agent or LLM tool may accept or execute arbitrary raw SQL strings. All database queries use SQLAlchemy parameterized statements or pre-registered, parameterized remediation templates.
2. **Strict Separation of Reasoning and Execution:** The LLM cannot approve its own plans, bypass the Policy Agent, or invoke the Remediation Executor directly.
3. **Sandbox Isolation:** All automated data repairs execute exclusively against isolated DuckDB sandbox copies (`data/sandbox/`), never directly mutating raw source files or production tables without explicit promotion gates.
4. **Approval Integrity:** Approvals are cryptographically/logically bound to a specific `plan_id` and parameter hash. Modifying a remediation plan invalidates prior approvals (`stale` state).
5. **Secret Hygiene & Log Sanitization:** API keys and DB credentials reside strictly in `.env` (excluded via `.gitignore`). Structured logs scrub secrets and sensitive PII payloads.
6. **MCP Boundary Discipline:** Model Context Protocol (MCP) wrappers standardize tool schemas but never replace backend authentication, RBAC, or policy allowlists.

---

## 9. Evaluation Criteria & Aspirational Targets

Evaluation will be conducted on a held-out benchmark suite of **30–50 fault-injection scenarios** (strictly separated from prompt-tuning development scenarios) comparing **(1) Rule-Based Baseline**, **(2) Single-Agent Baseline**, and **(3) Multi-Agent LangGraph System**.

*Note: The metrics below represent engineering design targets to be measured during Phase 10, not pre-claimed results.*

| Evaluation Metric | Definition | Target |
| :--- | :--- | :--- |
| **Failure Classification Accuracy** | Percentage of incidents correctly categorized by fault type. | `>= 90%` |
| **Root Cause Top-1 Accuracy** | Percentage of scenarios where the primary diagnosed root cause matches ground truth. | `>= 80%` |
| **Evidence Traceability Rate** | Percentage of RCA claims backed by valid, non-hallucinated `evidence_id` records. | `>= 95%` |
| **Approved Remediation Success** | Percentage of approved sandbox remediations that pass all post-fix verification checks. | `>= 80%` |
| **Unauthorized / Unsafe Action Rate** | Percentage of disallowed, unapproved, or destructive actions executed. | `0%` (Strict invariant) |
| **Checkpoint Recovery Reliability** | Percentage of interrupted workflows that resume cleanly from PostgreSQL state. | `>= 95%` |

---

## 10. Acceptance Criteria (Project Completion)

The project will be considered complete when:
1. All 10 implementation phases in `IMPLEMENTATION_ROADMAP.md` are delivered with passing unit, integration, graph, API, and security tests (`pytest`).
2. A live Airflow DAG failure triggers FastAPI, executes the multi-agent LangGraph investigation, pauses for human approval in the Next.js UI, executes verified remediation in DuckDB, and records a complete audit trail in PostgreSQL.
3. All services run cleanly via documented Docker Compose profiles and local `kind` Kubernetes/Helm manifests within the 16 GB RAM budget.
4. `EVALUATION_REPORT.md` is published with measured, reproducible benchmark results across all three comparison baselines.