# Data Pipeline for AI Applications

Minimal, production-structured ETL pipeline that ingests REST API data, validates and normalizes records, and loads them idempotently into PostgreSQL for downstream AI workflows.

## Features

- **Extract (`pipeline/extract.py`)**: Fetches JSON payloads from REST APIs with timeout protection and exponential-backoff retries on transient errors (`429`, `5xx`, network timeouts).
- **Transform & Validate (`pipeline/transform.py`)**: Enforces schema rules with Pydantic, deduplicates records, computes deterministic SHA-256 content hashes, and quarantines malformed records instead of dropping them.
- **Load (`pipeline/load.py`)**: Performs transactional, idempotent upserts (`ON CONFLICT DO UPDATE`) into `ai_documents` and preserves invalid payloads in `dead_letter_records`.
- **Containerized & Automated**: Includes `Dockerfile`, `docker-compose.yml` (PostgreSQL 16 + pipeline), and GitHub Actions CI (`.github/workflows/ci.yml`).

## Project Structure

```text
├── .github/workflows/ci.yml   # Runs pytest and verifies Docker build
├── pipeline/
│   ├── config.py              # Environment-driven settings
│   ├── extract.py             # REST API client with retry/backoff
│   ├── transform.py           # Pydantic validation & dead-letter quarantine
│   ├── load.py                # Transactional PostgreSQL upsert loader
│   └── main.py                # ETL orchestration entrypoint
├── tests/
│   └── test_pipeline.py       # Unit & DB integration tests
├── Dockerfile
├── docker-compose.yml
└── requirements.txt
```

## Quickstart

### Run with Docker Compose

```bash
docker compose up --build --abort-on-container-exit
```

### Run Locally

```bash
pip install -r requirements.txt
cp .env.example .env
python -m pipeline.main
```

### Run Tests

```bash
pytest -v
```
