# Contributing

LakeForge is an open-source reference architecture. The current local slice is a Python operational source, a JSONL landing zone, published data contracts, Bronze, Silver, and Gold Delta tables, telemetry quality checks, a local Kafka stream for telemetry, three quality-gated domain products, a lineage record built from those manifests, a run index rebuilt from those records, a local layout benchmark for telemetry, and a Terraform root for a development resource group, ADLS Gen2, a Premium Databricks workspace, and a Key Vault with no stored secrets. `lakeforge fabric` writes an undeployed OneLake target, and a Fabric capacity is not in that root. Kubernetes is not the runtime: PostgreSQL and Kafka stay on Compose, and Spark stays `local[1]`. `lakeforge query` reads one published product. LakeForge does not import ForgeFlow. Event Hubs is not in that root. The real Azure apply stays idle. Later milestones are documented as planned and are not implemented until their own work starts.

## Setup

Install [uv](https://docs.astral.sh/uv/), Java 17 or 21, and Docker Desktop. From the repository root:

```powershell
uv python install 3.12
uv sync
Copy-Item .env.example .env
docker compose up -d --wait
```

The Compose password is a local dummy for synthetic data. Do not reuse it, and do not commit `.env`.

## Checks

```powershell
uv run ruff check .
uv run ruff format --check .
uv run mypy
uv run pytest
terraform -chdir=infra/azure fmt -check
terraform -chdir=infra/azure init -backend=false
terraform -chdir=infra/azure validate
terraform -chdir=infra/azure test
```

`uv run ruff format .` applies the formatter.

Integration tests expect PostgreSQL. They skip when the server cannot be reached, with the command `docker compose up -d --wait`. Authentication and schema errors fail the test. GitHub Actions runs the integration tests against a PostgreSQL 17.11 service and must not skip them. Spark integration tests share one session from `tests/integration/conftest.py` and pass it into the command. The command stops a session only when it created that session.

## Scope

Keep production logic in `src/lakeforge`. Do not commit generated landing files or large synthetic datasets. Do not introduce a later-milestone technology inside an unrelated change.

## License

This project is licensed under the MIT License. See `LICENSE`.
