# AI Data Intelligence Cloud

[![GitHub Repository](https://img.shields.io/badge/GitHub-Lakshmidurga250%2FAI--Data--Intelligence----cloud-181717.svg?logo=github)](https://github.com/Lakshmidurga250/AI-Data-Intelligence--cloud)
[![Continuous Integration](https://github.com/Lakshmidurga250/AI-Data-Intelligence--cloud/actions/workflows/ci.yml/badge.svg)](https://github.com/Lakshmidurga250/AI-Data-Intelligence--cloud/actions/workflows/ci.yml)
[![GitHub Commits](https://img.shields.io/badge/GitHub%20Commits-319%20Total%20%7C%20317%20on%20main-blue.svg)](https://github.com/Lakshmidurga250/AI-Data-Intelligence--cloud/commits/main)
[![GitHub Pull Requests](https://img.shields.io/badge/GitHub%20PRs-106%20Total%20(105%20Merged%20%7C%201%20Open)-brightgreen.svg)](https://github.com/Lakshmidurga250/AI-Data-Intelligence--cloud/pulls)
[![FastAPI](https://img.shields.io/badge/Backend-FastAPI-009688.svg)](https://fastapi.tiangolo.com/)
[![React](https://img.shields.io/badge/Frontend-React%2019-61DAFB.svg)](https://react.dev/)
[![TypeScript](https://img.shields.io/badge/Language-TypeScript%206-3178C6.svg)](https://www.typescriptlang.org/)
[![Tailwind CSS](https://img.shields.io/badge/Styles-Tailwind%20CSS%20v4-38B2AC.svg)](https://tailwindcss.com/)

A modular, full-stack enterprise data intelligence and AI cloud platform built for multi-format data ingestion, automated schema inference, visual ETL pipeline construction, data quality rules, and machine learning operations.

> **GitHub Repository:** [https://github.com/Lakshmidurga250/AI-Data-Intelligence--cloud](https://github.com/Lakshmidurga250/AI-Data-Intelligence--cloud)

---

## Architecture Overview

Built as a **Modular Monolith** with decoupled background workers:
- **Backend:** Python 3.12+ / 3.14 with FastAPI, Pydantic Settings, and async architecture.
- **Frontend:** React 19, TypeScript, Vite 8, Tailwind CSS v4, Lucide Icons.
- **Testing:** Pytest for backend, Vitest & React Testing Library for frontend.
- **Code Quality:** Reproducible zero-padding LOC reporting script (`scripts/count_loc.py`).
- **Orchestration:** Docker Compose development environment and GitHub Actions CI.

For detailed architecture diagrams and layer boundaries, see [docs/architecture.md](docs/architecture.md).

---

## Quickstart Guide (Windows PowerShell)

All commands are tested and verified on Windows PowerShell.

### 0. Clone the Repository
```powershell
git clone https://github.com/Lakshmidurga250/AI-Data-Intelligence--cloud.git
cd AI-Data-Intelligence--cloud
```

### 1. Set Up Python Backend Virtual Environment
```powershell
# Create the virtual environment
python -m venv .venv

# Install dependencies into .venv
.\.venv\Scripts\python.exe -m pip install -r backend/requirements-dev.txt
```

### 2. Set Up Frontend
```powershell
# Install Node dependencies using npm.cmd (bypasses execution policy restrictions)
npm.cmd install --prefix frontend
```

### 3. Configure Environment
```powershell
# Create your local .env file
Copy-Item .env.example .env
```

---

## Running Verification & Tests

### Run Backend Tests (Pytest - 76 Tests)
```powershell
.\.venv\Scripts\pytest.exe
```

### Run Frontend Tests (Vitest - 25 Tests)
```powershell
npm.cmd test --prefix frontend
```

### Run Frontend Production Build
```powershell
npm.cmd run build --prefix frontend
```

### Run Reproducible LOC & Anti-Padding Audit
```powershell
.\.venv\Scripts\python.exe scripts\count_loc.py
```

### Run Full Platform with Docker Compose
```powershell
docker compose up --build
```

---

## Starting Development Servers

To run the full stack locally:

### Terminal 1: Backend Server (FastAPI)
```powershell
.\.venv\Scripts\uvicorn.exe backend.app.main:app --reload --host 127.0.0.1 --port 8000
```
- API Root: `http://127.0.0.1:8000/`
- Health Diagnostic: `http://127.0.0.1:8000/api/v1/health`
- Interactive OpenAPI Docs: `http://127.0.0.1:8000/api/v1/docs`

### Terminal 2: Frontend Server (Vite)
```powershell
cd frontend
npm.cmd run dev
```
- Web Application: `http://localhost:5173/`

---

## Progressive Implementation Roadmap

| Phase | Module | Status |
| :---: | :--- | :---: |
| **0** | **Foundation, Tooling & Monorepo Architecture** | **COMPLETED & VERIFIED** |
| **1** | **Identity, Authentication & Workspace Isolation** | **COMPLETED & VERIFIED** |
| **2** | **Multi-Format Ingestion (CSV, JSON, Excel, Parquet)** | **COMPLETED & VERIFIED** |
| **3** | **Dataset Catalog, Schema Inference & Profiling** | **COMPLETED & VERIFIED** |
| **4** | **Data Cleaning & Transformation Operators** | **COMPLETED & VERIFIED** |
| **5** | **Visual ETL Pipeline Builder (DAG Topological Execution)** | **COMPLETED & VERIFIED** |
| **6** | **Async Background Workers & Job Scheduling (Celery/Redis)** | **COMPLETED & VERIFIED** |
| **7** | **Data Quality Rules, Validation & Alerts (Health Grading)** | **COMPLETED & VERIFIED** |
| **8** | **Data Lineage, Ownership & Governance (PII Classifier)** | **COMPLETED & VERIFIED** |
| **9** | **AutoML Operations, Model Registry & Online Inference** | **COMPLETED & VERIFIED** |
| **10** | **Interactive Analytics & BI Dashboards (Aggregations Engine)** | **COMPLETED & VERIFIED** |
| **11** | **AI Data Intelligence Assistant (Conversational Analytics)** | **COMPLETED & VERIFIED** |
| **12** | **Platform Hardening, Enterprise Deployment & Orchestration** | **COMPLETED & VERIFIED** |

See [PROJECT_STATUS.md](PROJECT_STATUS.md) and [docs/backlog.md](docs/backlog.md) for full details.

---

## GitHub Contributions and Development Workflow

**AI Data Intelligence Cloud** is developed and maintained on GitHub at **[`Lakshmidurga250/AI-Data-Intelligence--cloud`](https://github.com/Lakshmidurga250/AI-Data-Intelligence--cloud)** using a structured feature-branch, Pull Request, and automated CI engineering workflow:

- **Feature-Branch & Pull Request Workflow**: Platform capabilities—spanning enterprise connectors (`BigQuery`, `Redshift`, `Salesforce`, `SAP`, `ServiceNow`, `Databricks`, `Kafka`, `ClickHouse`, `Elasticsearch`), industry vertical packs (`FHIR`, `AML`, `SmartGrid`, `SCADA`, `SIEM`), data quality & drift engines, governance (`GDPR`, `CCPA`, `SOC 2`, `HIPAA`), ETL/DAG operators, ML feature stores/explainability, BI analytics, and AI copilot modules—were built across `feature/pr-002-*` through `feature/pr-106-*` branches and submitted as **106 Pull Requests** (`#1`–`#106`, with **105 merged** into `main` and **1 open** PR).
- **Contribution Standards**: Repository development guidelines are documented in [`docs/contributing.md`](docs/contributing.md).
- **Automated GitHub Actions CI**: Pushes and Pull Requests targeting `main` trigger [`.github/workflows/ci.yml`](.github/workflows/ci.yml) (`Continuous Integration`), executing three jobs:
  - `backend-test`: Python `3.12` setup (`backend/requirements-dev.txt`) and `pytest backend/tests -v`.
  - `frontend-test`: Node.js `22` setup (`npm ci`), Vitest unit tests (`npm run test`), and production TypeScript build (`npm run build`).
  - `loc-quality-audit`: Python `3.12` execution of `python scripts/count_loc.py`.
- **Contribution Activity**: Across all branches (`319` commits total), Git history records contributions from `lakshmidurga250` (`159`), `lakshmidurga_ds` (`107`), and `@ttejaswar` (`53`). On the default `main` branch (`317` commits), GitHub attributes `264` contributions to `@Lakshmidurga250` and `53` to `@ttejaswar`.

### GitHub Repository Statistics

| Metric | Verified Value | Details |
|---|---|---|
| **GitHub Repository** | [`Lakshmidurga250/AI-Data-Intelligence--cloud`](https://github.com/Lakshmidurga250/AI-Data-Intelligence--cloud) | Public repository (default branch: `main`) |
| **Total Commits (All Branches)** | **319** | 317 on `main` + 2 commits on `test-feature-1` |
| **Default Branch Commits (`main`)** | **317** | Verified on `origin/main` |
| **Total Pull Requests** | **106** | PRs [`#1`–`#106`](https://github.com/Lakshmidurga250/AI-Data-Intelligence--cloud/pulls) |
| **Merged Pull Requests** | **105** | Integrated into `main` |
| **Open Pull Requests** | **1** | 1 PR currently open (not counted as merged) |
| **Closed (Unmerged) Pull Requests** | **0** | No closed-unmerged PRs |
| **Branches** | **107** | `main`, `test-feature-1`, and 105 `feature/pr-*` branches |
| **GitHub Actions Workflows** | **1 active (`Continuous Integration`)** | [`.github/workflows/ci.yml`](https://github.com/Lakshmidurga250/AI-Data-Intelligence--cloud/actions) — 216 workflow runs recorded |
| **Contributors** | **2 GitHub accounts** | `@Lakshmidurga250` (264 on `main` / 266 all branches), `@ttejaswar` (53) |
| **Academic Milestones (80+ PRs / 100+ Commits)** | **Met** | 106 total / 105 merged PRs (>= 80) and 319 total / 317 `main` commits (>= 100) |
