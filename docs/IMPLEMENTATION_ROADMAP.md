# Implementation Roadmap (`IMPLEMENTATION_ROADMAP.md`)
**Project:** DataOps AI — Autonomous Data Infrastructure Reliability & Governance Platform  
**Version:** 1.0 | **Workspace:** `D:\Projects\DataOps-AI` | **Python Target:** `3.13.5` in `D:\Projects\DataOps-AI\.venv`  

---

## 1. Core Execution & Hardware Rules

- **Single Workspace & Venv:** Keep all project files and `.venv` under `D:\Projects\DataOps-AI`. Do not create duplicate repos or put large data/models/images on `C:`.
- **Incremental Build:** Create only the folders and install only the packages needed for the current phase; verify Python 3.13.5 wheel/version compatibility before adding heavy packages (`dbt-core`, `apache-airflow`, `langgraph`, `duckdb`, `psycopg`).
- **16 GB RAM & 6 GB VRAM Discipline:** Use staged Docker Compose profiles (`dev`, `data-pipeline`, `observability`, `frontend`); check VRAM via `ollama ps` and container memory via `docker stats --no-stream`; never run full Airflow + `kind` together without checking RAM headroom.
- **Zero Mandatory Cost:** Always support deterministic Mock Mode and local Ollama (`Qwen 2.5 3B`, `Llama 3.1 8B`); do not require paid cloud APIs or managed infrastructure.

---

## 2. Phase-by-Phase Roadmap (Phases 0–10)

### Phase 0 — Environment & Documentation Foundation
- **Deliverables:** `PRD.md`, `SDD.md`, `AGENT_SPECIFICATION.md`, `IMPLEMENTATION_ROADMAP.md`, initialized Git repo, `.venv` on `D:`, confirmed Docker Desktop disk path (`D:\DockerDesktopWSL`) and `D:` free space.
- **Tests & Exit Criteria:** `git status` and `.venv` Python 3.13.5 check pass; all four design docs reviewed and committed (`docs: add core architecture and planning documents`).

### Phase 1 — Core Foundation & Minimal Workflow
- **Folders/Files:** `src/dataops_ai/` (`__init__.py`, `core/config.py`, `core/logging.py`, `core/llm_provider.py`, `core/llm_registry.py`, `schemas/incident.py`, `graph/state.py`, `graph/builder.py`, `api/main.py`), `configs/app.yaml`, `.env.example`, `.gitignore`, `pyproject.toml`, `tests/unit/`.
- **Deliverables:** Config loader, structured logger, `LLMProvider` with `mock` + `ollama`, minimal LangGraph incident workflow, one real investigation tool, `GET /health` endpoint, initial `pytest` suite.
- **Tests & Exit Criteria:** `pytest tests/unit` passes in mock mode; local workflow runs end-to-end (`feat: implement phase 1 core foundation and initial graph`).

### Phase 2 — Data Engineering, Lineage & Quality Layer
- **Folders/Files:** `src/dataops_ai/pipelines/`, `src/dataops_ai/detection/`, `src/dataops_ai/tools/lineage_tools.py`, `src/dataops_ai/tools/quality_tools.py`, `src/dataops_ai/database/`, `database/migrations/`, `dbt_project/`, `data/synthetic/`, `scripts/seed_data.py`, `scripts/inject_fault.py`.
- **Deliverables:** PostgreSQL + Alembic schema, DuckDB analytical setup, synthetic data generator, Pandera quality checks, `dbt Core` models/tests, and deterministic `NetworkX` lineage traversal.
- **Tests & Exit Criteria:** Seed script and fault injector reproduce schema drift, null/duplicate spikes, and freshness issues; `NetworkX` lineage and Pandera tests pass (`feat: add data pipelines, dbt, pandera, and networkx lineage`).

### Phase 3 — Full Multi-Agent Investigation & Checkpointing
- **Folders/Files:** Remaining agents under `src/dataops_ai/agents/` (`pipeline_investigator.py`, `data_quality_agent.py`, `lineage_agent.py`, `observability_agent.py`, `rca_agent.py`), `src/dataops_ai/graph/` (`nodes.py`, `routing.py`, `checkpointer.py`), remaining investigation tools, `tests/graph/`.
- **Deliverables:** Parallel/conditional specialist investigation, evidence registry, structured `RCAReport` with `evidence_id` links, and durable PostgreSQL checkpointing.
- **Tests & Exit Criteria:** Graph tests verify conditional routing, missing-evidence handling, and checkpoint persistence across restarts (`feat: implement multi-agent investigation and persistent checkpoints`).

### Phase 4 — Policy Gate, Human Approval & Sandbox Remediation
- **Folders/Files:** `src/dataops_ai/agents/` (`recovery_planner.py`, `policy_agent.py`, `remediation_agent.py`, `verification_agent.py`), `src/dataops_ai/remediation/`, `src/dataops_ai/graph/interrupts.py`, `configs/policies.yaml`, `data/sandbox/`, `tests/remediation/`, `tests/security/`.
- **Deliverables:** Allowlist policy validator, `plan_hash` approval binding, LangGraph `interrupt()`/`resume()`, isolated DuckDB sandbox execution, idempotency keys, post-fix verification, and audit logging.
- **Tests & Exit Criteria:** Security and remediation tests block unapproved/stale/invalid actions and verify end-to-end sandbox recovery (`feat: add policy gate, human approval interrupts, and sandbox remediation`).

### Phase 5 — Apache Airflow & Webhook Integration
- **Folders/Files:** `airflow/dags/`, `src/dataops_ai/api/routes/webhooks.py`, `src/dataops_ai/tools/airflow_tools.py`, `infrastructure/docker/compose.yaml` (`data-pipeline` profile), `tests/integration/`.
- **Deliverables:** Airflow DAGs with `on_failure_callback`, idempotent FastAPI webhook intake, and live incident creation/workflow start on task failure.
- **Tests & Exit Criteria:** Failing a test DAG creates one incident in PostgreSQL and starts LangGraph (`feat: integrate airflow failure callbacks and idempotent webhook`).

### Phase 6 — Next.js Operational Dashboard
- **Folders/Files:** `frontend/` (`app/`, `components/`, `lib/`, `types/`, `package.json`, `tsconfig.json`), FastAPI routes for incidents, approvals, workflows, and pipelines.
- **Deliverables:** Responsive React/Next.js/TypeScript UI covering Overview, Incident List, Incident Detail, Approval UI (approve/reject with confirmation), Lineage, Pipelines, and Observability/Evaluation views.
- **Tests & Exit Criteria:** End-to-end flow works from incident list to approval/rejection without raw SQL or direct remediation calls from UI (`feat: build nextjs incident and approval dashboard`).

### Phase 7 — Observability Stack (Prometheus, Grafana, Loki, OpenTelemetry)
- **Folders/Files:** `observability/` (`prometheus/`, `grafana/`, `loki/`, `otel/`), `src/dataops_ai/core/logging.py`, instrumentation hooks, `infrastructure/docker/compose.yaml` (`observability` profile).
- **Deliverables:** Structured JSON logs with secret/PII redaction, Prometheus metrics, Grafana dashboards, Loki log queries, and OpenTelemetry trace IDs across API, graph, and tools.
- **Tests & Exit Criteria:** Metrics, logs, and traces appear during a workflow run with zero secret leaks (`feat: add prometheus, grafana, loki, and opentelemetry instrumentation`).

### Phase 8 — Docker Profiles & GitHub Actions CI/CD
- **Folders/Files:** `docker/api/Dockerfile`, `docker/frontend/Dockerfile`, `docker/airflow/Dockerfile`, `infrastructure/docker/compose.yaml` (profiles: `dev`, `data-pipeline`, `observability`, `frontend`, `full`), `.github/workflows/`, `.dockerignore`.
- **Deliverables:** Staged Docker Compose profiles, health checks, `.env.example`, and automated CI for linting, unit/graph/API/security tests, and image builds.
- **Tests & Exit Criteria:** CI pipeline passes on pull/push; `docker stats --no-stream` stays within 16 GB RAM budget (`ci: add docker compose profiles and github actions pipeline`).

### Phase 9 — Local Kubernetes (`kind`), Helm & Terraform
- **Folders/Files:** `infrastructure/kubernetes/`, `infrastructure/helm/dataops-ai/`, `infrastructure/terraform/`.
- **Deliverables:** Local `kind` cluster manifests/Helm chart (deployments, services, ConfigMaps, secret refs, probes, resource limits) and local-first Terraform modules for a concrete local resource use case.
- **Tests & Exit Criteria:** Helm deployment passes health probes and pod-restart recovery on `kind` within RAM limits (`feat: add local kind kubernetes, helm chart, and terraform config`).

### Phase 10 — Fault-Injection Benchmark & Final Release
- **Folders/Files:** `src/dataops_ai/evaluation/`, `data/benchmark/`, `scripts/run_benchmark.py`, `docs/EVALUATION_REPORT.md`, `README.md`.
- **Deliverables:** 30–50 reproducible fault scenarios split into dev and held-out sets; comparison across Rule-Based, Single-Agent, and Multi-Agent LangGraph; measured metrics in `EVALUATION_REPORT.md` and final release prep.
- **Tests & Exit Criteria:** Full benchmark runs reproducibly without leaking dev scenarios into held-out scores (`test: add fault-injection benchmark and evaluation report`).

---

## 3. Troubleshooting Quick Checks

- **Python / `.venv` mismatch:** Always activate `D:\Projects\DataOps-AI\.venv\Scripts\Activate.ps1` and check `python --version` (`3.13.5`) before installing packages.
- **Docker storage on `C:` instead of `D:`:** Check `D:\DockerDesktopWSL` in Docker Desktop settings; never manually move or delete WSL virtual disk files or run `wsl --unregister` as a migration shortcut.
- **High RAM or VRAM usage:** Stop unused Compose profiles (`docker compose down`) and check `ollama ps` / `docker stats --no-stream` before starting heavy services.