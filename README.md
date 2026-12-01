# LakeForge

Open-source reference architecture for an industrial fleet lakehouse. The domain is synthetic: vehicles, telemetry, and, in later milestones, maintenance and operations. No employer data belongs in this repository.

Milestone 15 is a local operational source, a JSONL landing zone, published data contracts, Bronze, Silver, and Gold Delta tables, telemetry quality checks, a local Kafka stream for telemetry, three quality-gated domain products, a lineage record built from those manifests, a local layout benchmark for telemetry, and a Terraform root for a development resource group, an ADLS Gen2 account, a Premium Databricks workspace, and a Key Vault with no stored secrets. `lakeforge fabric` writes an undeployed OneLake target for that catalog. PostgreSQL and Kafka run from Docker Compose, and Spark stays `local[1]`. Kubernetes is not used. `lakeforge query` reads one published product for an outside program and does not import ForgeFlow. Gold stays the unfiltered activity snapshot. The real Azure apply stays idle. Event Hubs is not in the root. `terraform test` applies that module to a mocked provider.

```
synthetic generator
        |
        v
PostgreSQL source simulation
        |
        v
full-snapshot batch extract
        |
        v
JSONL landing zone + manifest
        |
        v
published contract check
        |
        v
local Spark session
        |
        v
Bronze Delta tables
        |
        v
Silver conformed tables
        |
        v
Gold activity tables

quality checks read Silver and write violations beside the rows that pass
        |
        v
fleet, operations, and maintenance products

telemetry JSONL can also be published to local Kafka and loaded by Structured Streaming
```

## Status

| Area | State |
| --- | --- |
| Python 3.12 package, uv lockfile, Ruff, mypy, pytest | Implemented |
| Environment-based configuration and JSON logging | Implemented |
| Deterministic sites, vehicles, telemetry, alarms, and work orders | Implemented |
| PostgreSQL 17 source simulation and Docker Compose | Implemented |
| Full-snapshot extract to a JSONL landing run | Implemented |
| Fixed telemetry anomaly catalog for later quality checks | Implemented |
| Local PySpark 4.2 and Bronze Delta tables | Implemented |
| GitHub Actions lint, type check, and tests | Implemented |
| Silver conformed tables and Gold activity tables | Implemented |
| Telemetry quality checks and quarantine | Implemented |
| Contracts and schema evolution | Implemented |
| Local Kafka and Structured Streaming for telemetry | Implemented |
| Domain products for fleet, operations, and maintenance | Implemented |
| Run lineage from landing, medallion, quality, and product manifests | Implemented |
| Lineage run index rebuilt from the stored lineage records | Implemented |
| Telemetry layout benchmark at 1, 10, and 50 million events | Implemented |
| Terraform dev resource group, ADLS Gen2, a Premium Databricks workspace, and a Key Vault, checked by a mock apply | Implemented |
| Live Azure apply | Idle until a subscription is available |
| Azure Event Hubs | Left out; a Standard namespace bills for every hour it exists |
| Fabric | Compared; no capacity, because an F SKU bills while it is running |
| OpenTelemetry, Prometheus, Grafana | Planned |
| Kubernetes | Declined; Compose runs PostgreSQL and Kafka, and Spark stays `local[1]` |
| ForgeFlow | A local product read; LakeForge does not import ForgeFlow |

Architecture: [docs/architecture/overview.md](docs/architecture/overview.md). Milestone 17 detail: [docs/architecture/milestone-17.md](docs/architecture/milestone-17.md). The shared Spark test session is [docs/architecture/milestone-16.md](docs/architecture/milestone-16.md). The ForgeFlow boundary is [docs/architecture/milestone-15.md](docs/architecture/milestone-15.md). Decisions: [docs/adr](docs/adr).

## Prerequisites

- [uv](https://docs.astral.sh/uv/)
- Java 17 or 21 on `PATH` for local Spark
- Docker Desktop, with the engine running
- Host port 54329 available for PostgreSQL
- Host port 19092 available for Kafka
- Terraform 1.17.2 for the Azure foundation checks

uv installs CPython 3.12. A system Python is optional.

## Local setup

From the repository root in PowerShell:

```powershell
uv python install 3.12
uv sync
Copy-Item .env.example .env
docker compose up -d --wait
uv run lakeforge pipeline
```

The default pipeline uses profile `dev` and seed 42. It loads 2 sites, 8 vehicles, 769 telemetry events (768 clean readings plus one duplicate), 17 alarms, and 1 work order, then writes:

```
data/landing/run_id=<run_id>/
    manifest.json
    sites.jsonl
    vehicles.jsonl
    telemetry_events.jsonl
    alarms.jsonl
    work_orders.jsonl
    anomalies.json
```

`data/` is gitignored. Logs are one JSON object per line on stdout and include `run_id` and `row_count`.

The database user and password in Compose are the local dummy `lakeforge`. They are for this synthetic database only.

## Commands

```powershell
uv run lakeforge generate
uv run lakeforge ingest
uv run lakeforge pipeline --profile tiny
uv run lakeforge pipeline --profile dev --no-anomalies
uv run lakeforge contract --landing-run data/landing/run_id=<id>
uv run lakeforge bronze --landing-run data/landing/run_id=<id>
uv run lakeforge silver --bronze-run data/bronze/run_id=<id>
uv run lakeforge gold --silver-run data/silver/run_id=<id>
uv run lakeforge quality --silver-run data/silver/run_id=<id>
uv run lakeforge publish --landing-run data/landing/run_id=<id>
uv run lakeforge stream
uv run lakeforge product --silver-run data/silver/run_id=<id> --quality-run data/quality/run_id=<id>
uv run lakeforge lineage --landing-run data/landing/run_id=<id>
uv run lakeforge lineage-index
uv run lakeforge fabric
uv run lakeforge query --product fleet.vehicle_activity --products-run data/products/run_id=<id>
```

The Azure foundation is a separate root. These commands check it without an Azure login:

```powershell
terraform -chdir=infra/azure fmt -check
terraform -chdir=infra/azure init -backend=false
terraform -chdir=infra/azure validate
terraform -chdir=infra/azure test
```

Profiles are `tiny`, `dev`, and `large`. `large` is a bigger development dataset (20 vehicles, 7 days, 13440 clean telemetry rows), not a benchmark. `generate` drops and recreates the source schema, then replaces the snapshot. `ingest` extracts the current snapshot, writes `seed: null`, and does not write `anomalies.json`. `pipeline` does both, records the seed, and writes the anomaly catalog. `contract` checks that landing directory against `contracts/` and writes a report under `data/contracts/run_id=<id>/`. `bronze` runs the same check, then overwrites local Delta tables under `data/bronze/run_id=<id>/`. It does not copy `anomalies.json`. Telemetry may carry an optional `payload_kg`; this generator leaves it null. `silver` conforms that Bronze run, and `gold` writes `vehicle_activity` and `site_activity`. Invalid telemetry stays in Silver. Gold counts it and does not average it. `quality` writes the failing telemetry rows and the rows that pass. It does not read `anomalies.json` and does not rewrite Silver or Gold. `publish` sends that landing run's telemetry to Kafka after the contract check. `stream` merges the topic into `data/stream/telemetry_events` by `event_id` and then stops. A second publish of the same events leaves one row per event id. `product` publishes `fleet.vehicle_activity`, `operations.site_activity`, and `maintenance.alarm_events` from that Silver run and its quality output. Event counts use `telemetry_passed`. A reference-rule failure blocks the publication. The descriptors in `products/` name the domain as owner, version 1, freshness `snapshot`, and classification `synthetic`. `lineage` reads the manifests for that landing run and writes `data/lineage/run_id=<id>/lineage.json`, then rebuilds `data/lineage/index.json` from the lineage files in that directory. `lineage-index` rebuilds the index without writing a new lineage file. The index copies run ids, stage status, durations, dataset counts, contract violations, and quality counts. Status stays `present` or `absent`. A missing manifest is not recorded as a failure. Edges stay in the per-run file. Neither command starts Spark. `bench --scale smoke` checks the harness. `bench --scale 1m`, `10m`, and `50m` compare an unpartitioned Delta table with one partitioned by `event_date` on the local Spark session. The methodology is [benchmarks/methodology.md](benchmarks/methodology.md). Measured results are below. `fabric` writes `data/fabric/target.json` from `lineage/graph.json` and the descriptors in `products/`. The workspace is `lakeforge-dev-fabric` and the lakehouse is `lakeforge`. No capacity is declared, and the target is not deployed. `query` reads one of `fleet.vehicle_activity`, `operations.site_activity`, and `maintenance.alarm_events` from a published product run and writes `data/queries/run_id=<id>/<product>.json`. `fleet.vehicle_utilization_daily` and `maintenance.failure_events` are refused. The interface is [forgeflow/interface.json](forgeflow/interface.json). `large` stays a development profile. `terraform test` applies `infra/azure` to a mocked AzureRM provider. The module would create `lakeforge-dev-rg` in `westeurope`, the ADLS account `lakeforgedevlake` with TLS 1.2 and account keys disabled, filesystems for landing, bronze, silver, gold, quality, and products, the Premium workspace `lakeforge-dev-dbw`, and the Key Vault `lakeforge-dev-kv` with no secret values. Event Hubs is not in that root. The real `terraform plan`, `terraform apply`, and `terraform destroy` commands stay idle. Copy `infra/azure/terraform.tfvars.example` to `terraform.tfvars` and replace the subscription and tenant before that later apply. The example ids are nil UUIDs, and `terraform.tfvars` is gitignored.

## Benchmark

`lakeforge bench` measured these runs on this workstation. The session was `local[1]`. Seed 42. The filter is vehicle `VEH-0002` on `2026-01-12`. Seconds are whole seconds. File counts are the current Delta snapshot, and the partitioned read count is the `event_date=2026-01-12` directory before compaction. `smoke` is the test-suite check and is not listed here. The host was Windows 11 (`10.0.26300`), AMD64, 12 CPUs, 34076000256 bytes of memory, Python 3.12.15, Spark 4.2.0, and Delta 4.4.1.

| Scale | Rows | Unpartitioned write | Partitioned write | Unpartitioned query | Partitioned query | Unpartitioned files | Day files | Partition files | After compaction |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `1m` | 1,000,000 | 7 s | 5 s | 6 s | 3 s | 1 | 2 | 14 | 7 |
| `10m` | 10,000,000 | 31 s | 34 s | 6 s | 4 s | 1 | 2 | 14 | 7 |
| `50m` | 50,000,000 | 132 s | 161 s | 6 s | 4 s | 1 | 2 | 14 | 7 |

The one-day directory held 2 files. The unpartitioned table was 1 file, so the filter did not touch fewer files on the partitioned layout. Compaction reduced the partitioned snapshot from 14 files to 7. Query row counts were 7,143, 71,429, and 357,143.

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

Integration tests use PostgreSQL. If it is not running, they skip and tell you to start Compose. Start the database when you want the full suite:

```powershell
docker compose up -d --wait
uv run pytest
```

GitHub Actions runs the same lint, format, type check, and test commands against PostgreSQL 17.11, Kafka 4.4.0, and Temurin 17. A separate job installs Terraform 1.17.2 and runs `fmt`, `init`, `validate`, and `test` in `infra/azure`. That job has no Azure credentials. CI sets `LAKEFORGE_POSTGRES_PORT=5432` for the Actions service container. Local Compose publishes PostgreSQL on port 54329 and Kafka on port 19092. Pytest also starts a local Spark session for the Bronze, Silver, Gold, quality, contract, product, and streaming tests. The streaming tests skip when the broker is down.

## Locked toolchain

Python packages below are pinned in `uv.lock`. uv 0.12.23 produced that lockfile. The PostgreSQL image tag is pinned in Docker Compose and in CI.

| Tool | Version |
| --- | --- |
| CPython | 3.12.15 |
| uv | 0.12.23 |
| PostgreSQL image | `postgres:17.11` |
| psycopg | 3.3.6 |
| pydantic | 2.13.5 |
| pydantic-settings | 2.15.0 |
| pytest | 9.1.1 |
| Ruff | 0.16.10 |
| mypy | 2.4.0 |
| PySpark | 4.2.0 |
| delta-spark | 4.4.1 |
| Spark Kafka connector | `spark-sql-kafka-0-10_2.13` 4.2.0 |
| Kafka image | `apache/kafka:4.4.0` |
| Java for Spark | 17 or 21 |
| Terraform | 1.17.2 |
| AzureRM provider | 5.15.0 |

## License

MIT. See [LICENSE](LICENSE).
