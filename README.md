# DataOps AI

**Autonomous Data Infrastructure Reliability & Governance Platform**

DataOps AI is a local-first data reliability platform designed to detect data pipeline incidents, collect supporting evidence, investigate root causes, trace data lineage, plan remediation, and enforce human approval before executing recovery actions.

The project combines deterministic data validation and remediation with stateful AI-assisted workflows.

## Current Implementation

### Incident Investigation
- Structured incident input and workflow state management.
- Pipeline and incident evidence collection.
- Evidence-backed root cause analysis.
- Lineage investigation and critic-based validation.

### Data Quality
- Sample datasets for clean data, duplicate records, null spikes, and schema drift.
- DuckDB-based sandbox data processing.
- Deterministic data quality validation.

### Remediation and Human Approval
- Remediation planning using predefined templates.
- SHA-256 remediation plan integrity verification.
- Human-in-the-loop approval and rejection.
- LangGraph workflow interruption and resumption.
- Sandbox-only remediation execution.
- Post-remediation result reporting.

### Persistence
- PostgreSQL operational storage.
- PostgreSQL-backed LangGraph checkpoint persistence.
- Workflow recovery across separate Python processes.
- Local DuckDB sandbox storage.

### API and Testing
- FastAPI backend.
- Pytest unit and integration tests.
- PostgreSQL checkpoint recovery integration test.
- End-to-end workflow demonstration.

## Technology Stack

| Component | Technology |
|---|---|
| Language | Python |
| Workflow orchestration | LangGraph |
| API | FastAPI |
| Data processing | Pandas / DuckDB |
| Validation | Pydantic |
| Operational database | PostgreSQL |
| Workflow checkpoints | LangGraph PostgreSQL Checkpointer |
| Testing | Pytest |
| Containerization | Docker / Docker Compose |

## Project Structure

```text
DataOps-AI/
├── configs/
├── data/
│   ├── raw/
│   ├── sandbox/
│   └── postgres/
├── docs/
├── logs/
├── scripts/
│   ├── run_e2e_demo.py
│   └── test_checkpoint_recovery.py
├── src/
│   └── dataops_ai/
│       ├── api/
│       ├── core/
│       ├── graph/
│       ├── schemas/
│       └── storage/
├── tests/
├── .env.example
├── docker-compose.yml
├── Dockerfile
└── pyproject.toml
```

## Local Setup

### Requirements
- Python 3.11 or newer
- PostgreSQL 16 (or Docker Desktop)
- Git

### 1. Clone the repository

```bash
git clone <repository-url>
cd DataOps-AI
```

### 2. Create a virtual environment

Windows PowerShell:

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
```

### 3. Install dependencies

```powershell
python -m pip install --upgrade pip
python -m pip install -e ".[dev]"
```

### 4. Configure environment variables

Create a local `.env` file based on `.env.example`.

Configure `DATABASE_URL` with the connection details for your PostgreSQL database.

For example:

```dotenv
DATABASE_URL=postgresql://dataops:<password>@localhost:5432/dataops_ai
LANGGRAPH_CHECKPOINT_DATABASE_URL=postgresql://dataops:<password>@localhost:5432/dataops_ai
LLM_PROVIDER: ${LLM_PROVIDER:-mock}
```

Use your actual local PostgreSQL credentials. Do not commit `.env`.

## Docker Deployment

Start PostgreSQL:

```powershell
docker compose up -d postgres
```

Build and start the API:

```powershell
docker compose up --build -d
```

Check service status:

```powershell
docker compose ps
```

View API logs:

```powershell
docker compose logs -f dataops-api
```

The API is exposed on:

```text
http://localhost:8000
```

FastAPI interactive documentation:

```text
http://localhost:8000/docs
```

## Running Tests

Run the complete test suite:

```powershell
python -m pytest tests/ -q
```

Run the PostgreSQL checkpoint integration test:

```powershell
python -m pytest tests/test_postgres_checkpoint_integration.py -v
```

Run the cross-process checkpoint recovery demonstration:

```powershell
python scripts/test_checkpoint_recovery.py
```

The integration test verifies that a workflow can pause for human approval, persist its checkpoint in PostgreSQL, recover in a separate process, and resume with the original remediation plan integrity hash.

## End-to-End Demonstration

Run:

```powershell
python scripts/run_e2e_demo.py
```

The demonstration exercises incident investigation, remediation planning, human approval, and sandbox execution.

## Safety Design

The current implementation follows several important safety principles:

- LLM-generated reasoning does not independently authorize remediation.
- Remediation requires an explicit human approval decision.
- Remediation plans are integrity-checked before execution.
- Recovery actions use predefined templates.
- Data modifications are performed in an isolated DuckDB sandbox.
- Workflow checkpoints support interruption and recovery.

This is a development-stage implementation. It does not yet provide production authentication, complete role-based access control, or unrestricted production pipeline remediation.

## Roadmap

Planned areas of development include:

- Expanded agent specialization and orchestration.
- Stronger operational persistence and audit transactions.
- Authentication and role-based approval policies.
- Idempotent remediation and recovery controls.
- Airflow and dbt integration.
- Prometheus, Grafana, and OpenTelemetry observability.
- React / Next.js frontend.
- Broader integration, security, and evaluation testing.

## Project Status

The current test suite includes 26 passing tests, including a PostgreSQL cross-process checkpoint recovery integration test.

**Development status:** Active development.
