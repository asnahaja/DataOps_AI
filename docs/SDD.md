# Software Design Document (SDD)
**Project:** DataOps AI — Autonomous Data Infrastructure Reliability & Governance Platform  
**Version:** 1.0 | **Status:** Draft | **Workspace:** `D:\Projects\DataOps-AI`  

---

## 1. System Architecture & Component Responsibilities

DataOps AI separates deterministic infrastructure execution, stateful multi-agent reasoning, policy governance, and isolated remediation across clear boundaries:

| Component | Technology | Primary Responsibilities |
| :--- | :--- | :--- |
| **Orchestration & Scheduling** | Apache Airflow | DAG scheduling, task execution, retries, task logs, and `on_failure_callback` webhook dispatch. Does **not** perform RCA. |
| **Transformation & Testing** | dbt Core + Pandera | SQL staging/mart models, `dbt test` suites, and deterministic dataframe schema/freshness/null/duplicate checks. |
| **Multi-Agent Engine** | LangGraph | Stateful incident investigation, conditional routing, subgraphs, durable checkpoints, and human-approval interrupts. |
| **Lineage Engine** | NetworkX + dbt artifacts | Deterministic directed graph construction, upstream ancestor/downstream descendant traversal, and blast-radius mapping. |
| **API & Webhook Gateway** | FastAPI | Incident intake, Airflow failure webhook (idempotent), workflow status/resume, and human approve/reject endpoints. |
| **Operational Persistence** | PostgreSQL + SQLAlchemy + Alembic | Durable storage for incidents, evidence, diagnoses, remediation plans, approvals, actions, verifications, and audit events. |
| **Analytical & Sandbox Engine** | DuckDB | Local analytical tables, reproducible benchmark datasets, and isolated copy-on-write/sandbox data remediation. |
| **Cache & Ephemeral State** | Redis | Short-lived locks, rate limiting, and transient coordination (never the sole source of incident truth). |
| **Object / Artifact Store** | MinIO | Diagnostic snapshots, pipeline artifacts, evaluation reports, and exported bundles. |
| **Observability Stack** | Prometheus, Grafana, Loki, OpenTelemetry | Metrics (`Prometheus`), structured logs (`Loki`), dashboards (`Grafana`), and distributed trace context (`OpenTelemetry`). |
| **Frontend Dashboard** | Next.js, React, TypeScript | Incident queue, investigation timeline, lineage view, approval UI, pipeline/observability views, and benchmark results. |

---

## 2. End-to-End Event & Data Flow

```text
[Sources / Synthetic + Sample Data]
        │
        ▼
[Airflow DAG] ──► [dbt + Pandera Validation]
        │                     │
   (on failure)        (quality failure)
        ▼                     ▼
[FastAPI Webhook / Incidents API] ──(idempotency check)──► [PostgreSQL: incidents + audit_events]
                                                                    │
                                                                    ▼
                                                        [LangGraph Workflow]
                                         ┌──────────────────────────┼──────────────────────────┐
                                         ▼                          ▼                          ▼
                               [Pipeline & Quality]     [Lineage (NetworkX)]      [Observability (Prom/Loki)]
                                         └──────────────────────────┼──────────────────────────┘
                                                                    ▼
                                                         [RCA & Recovery Plan]
                                                                    │
                                                                    ▼
                                                   [Deterministic Policy Gate]
                                                                    │
                                                        (requires human sign-off)
                                                                    ▼
                                                  [LangGraph interrupt() -> Pause]
                                                                    │
                                                    [FastAPI /approve or /reject]
                                                                    │
                                            (approved)                │               (rejected)
                                                ▼                   │                   ▼
                                   [DuckDB Sandbox Executor]        │          [Mark REJECTED + Audit]
                                                │                   │
                                                ▼                   │
                                   [Post-Fix Pandera/dbt Verify]    │
                                                │                   │
                                                ▼                   │
                                   [PostgreSQL Close + MinIO Snapshot]