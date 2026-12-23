# Security Policy

## Supported Versions

This project is in active development (`0.1.0`). Only the latest commit on `main` receives security fixes.

| Version / Branch | Supported          |
| ---------------- | ------------------ |
| `main` (`0.1.0`) | :white_check_mark: |
| Older commits    | :x:                |

## Reporting a Vulnerability

Please **do not** report security vulnerabilities through public GitHub issues.

Instead, submit a private report via GitHub **Private Vulnerability Reporting**:
1. Open the repository **Security** tab.
2. Select **Report a vulnerability** and describe the issue.

If Private Vulnerability Reporting is not enabled, contact a repository maintainer directly through GitHub without posting vulnerability details publicly.

Please include:
- A brief description of the issue and affected area (e.g. ETL pipeline, Postgres migrations, Docker config, credential handling, or agentic analytics code).
- Steps to reproduce or a minimal proof of concept.
- Potential impact.

Maintainers will review and respond on a best-effort basis and coordinate fixes before any public disclosure.

## Project Security Practices

- **Secrets & credentials:** Never commit `.env`, `MINIO_ROOT_*`, `POSTGRES_*`, `POSTGRES_AGENT_PASSWORD`, Kaggle API tokens, or LLM API keys. Use [`.env.example`](../.env.example) as the template.
- **Database access:** Keep the read-only agent role (`POSTGRES_AGENT_USER` / `POSTGRES_AGENT_PASSWORD`) least-privileged, and avoid exposing local Docker Postgres or MinIO ports publicly.
- **Raw data & large files:** Do not commit raw datasets (`data/`) or files larger than `5 MB` (enforced by CI in [`.github/workflows/ci.yml`](workflows/ci.yml)).
- **Local hooks:** Run `pre-commit install` after cloning so `detect-private-key` and large-file checks run before every commit (see [`.pre-commit-config.yaml`](../.pre-commit-config.yaml)).
