# Architecture overview

LakeForge is a reference architecture for an industrial fleet data platform. All data in the repository is synthetic. This document separates the system that exists from the system that is planned.

## Implemented

Milestone 15 runs on a workstation. PostgreSQL is the simulated operational source. A Python process generates a deterministic snapshot, extracts it to a JSONL landing run, checks that run against published contracts, loads it into local Bronze Delta tables, conforms it to Silver, aggregates Gold activity tables, and writes telemetry quality violations beside the rows that pass. The same telemetry file can also be published to local Kafka and loaded by Structured Streaming into a separate Delta table. A quality-gated command publishes fleet, operations, and maintenance products from the Silver snapshot and the passed telemetry. `lakeforge lineage` reads those manifests and writes one lineage file for the landing run. `lakeforge lineage-index` rebuilds `data/lineage/index.json` from those files. A missing stage stays `absent`. `lakeforge bench` compares an unpartitioned telemetry layout with one partitioned by event date. `lakeforge fabric` writes an undeployed OneLake target for that catalog and records that no capacity is declared. `platform/runtime.json` records Docker Compose for PostgreSQL and Kafka, Spark on `local[1]`, and no Kubernetes cluster. `lakeforge query` reads one published product and writes `data/queries/run_id=<id>/<product>.json`. A separate Terraform root declares one development Azure resource group, an ADLS Gen2 account with account keys disabled, a Premium Databricks workspace, and a Key Vault that stores no secrets. `terraform test` applies that root to a mocked provider, and the real apply stays idle. Event Hubs is not in the root. Local Kafka remains the telemetry stream. Spark integration tests share one session and pass it into the command. The command stops a session only when it created that session.

```
synthetic generator
        |
        v
PostgreSQL 17  (schema source)
  sites, vehicles, telemetry_events, alarms, work_orders
        |
        v
full-snapshot extract
        |
        v
data/landing/run_id=<run_id>/
    sites.jsonl
    vehicles.jsonl
    telemetry_events.jsonl
    alarms.jsonl
    work_orders.jsonl
    anomalies.json
    manifest.json
        |
        v
lakeforge contract
        |
        v
data/contracts/run_id=<run_id>/
    manifest.json
    schema_violation.jsonl
        |
        v
lakeforge bronze  (same check, then local Spark)
        |
        v
data/bronze/run_id=<run_id>/
    sites, vehicles, telemetry_events, alarms, work_orders
    manifest.json
        |
        v
lakeforge silver
        |
        v
data/silver/run_id=<run_id>/
        |
        +-- lakeforge gold --> data/gold/run_id=<run_id>/
        |                      vehicle_activity, site_activity
        |
        +-- lakeforge quality --> data/quality/run_id=<run_id>/
                                 telemetry_violation, telemetry_passed
                                      |
                                      v
                            lakeforge product
                                      |
                                      v
                            data/products/run_id=<run_id>/
                                fleet_vehicle_activity
                                operations_site_activity
                                maintenance_alarm_events

telemetry_events.jsonl
        |
        v
lakeforge publish --> Kafka lakeforge.telemetry.events
        |
        v
lakeforge stream --> data/stream/telemetry_events
```

Telemetry is an externally produced machine event feed. It does not have a foreign key to vehicles. Sites, vehicles, alarms, and work orders stay relationally constrained. `anomalies.json` is the simulation answer key and is not an operational table.

The Python package is `lakeforge`:

| Module | Role |
| --- | --- |
| `lakeforge.domain` | Site, vehicle, telemetry, alarm, and work order records |
| `lakeforge.synthetic` | Profiles, seeded generation, and the fixed anomaly plan |
| `lakeforge.source` | PostgreSQL schema, load, and snapshot read |
| `lakeforge.ingest` | Landing writer and batch orchestration |
| `lakeforge.config` | Environment-based settings |
| `lakeforge.logging` | One JSON object per log line |
| `lakeforge.lakehouse` | Contracts, local Spark session, Bronze, Silver, Gold, quality, the telemetry stream, domain products, run lineage, the lineage run index, layout benchmarks, the undeployed Fabric target, and a product read |
| `lakeforge.cli` | `generate`, `ingest`, `pipeline`, `contract`, `bronze`, `silver`, `gold`, `quality`, `publish`, `stream`, `product`, `lineage`, `lineage-index`, `bench`, `fabric`, and `query` |

There is one schema definition: `src/lakeforge/source/schema.sql`. Compose mounts it, and generation executes it after dropping schema `source`.

Details are in [milestone-17.md](milestone-17.md). The shared Spark test session is recorded in [milestone-16.md](milestone-16.md). The ForgeFlow boundary is recorded in [milestone-15.md](milestone-15.md). The Kubernetes decision is recorded in [milestone-14.md](milestone-14.md). The Fabric comparison is recorded in [milestone-13.md](milestone-13.md). Layout benchmarks are recorded in [milestone-12.md](milestone-12.md). Run lineage is recorded in [milestone-11.md](milestone-11.md), Azure security in [milestone-10.md](milestone-10.md), Databricks and ADLS in [milestone-9.md](milestone-9.md), the Azure resource group in [milestone-8.md](milestone-8.md), domain products in [milestone-7.md](milestone-7.md), the telemetry stream in [milestone-6.md](milestone-6.md), contracts in [milestone-5.md](milestone-5.md), quality in [milestone-4.md](milestone-4.md), Silver and Gold in [milestone-3.md](milestone-3.md), Bronze in [milestone-2.md](milestone-2.md), the operational source in [milestone-1.md](milestone-1.md), and the first slice in [milestone-0.md](milestone-0.md). Decisions are in [../adr](../adr). The published contracts are in [../../contracts](../../contracts). The product descriptors are in [../../products](../../products). The lineage catalog is in [../../lineage](../../lineage). The benchmark methodology is in [../../benchmarks/methodology.md](../../benchmarks/methodology.md). The runtime record is in [../../platform/runtime.json](../../platform/runtime.json). The ForgeFlow interface is in [../../forgeflow/interface.json](../../forgeflow/interface.json). The Azure root is in [../../infra/azure](../../infra/azure).

## Planned

The following are not implemented. They are the direction for later milestones and are not available to run.

```
Sources
   |
   v
Batch + streaming ingestion
   |
   v
Bronze -> Silver -> Gold
   |
   v
Catalog, retention, and product APIs
   |
   v
Analytics / AI consumers
```

Planned technologies, each only when its milestone starts:

- A live Azure apply, which stays idle until a subscription is available
- OpenTelemetry, Prometheus, and Grafana

The JSONL landing zone remains the operational extract. Published contracts check that extract before Bronze. Bronze, Silver, and Gold are local Delta snapshots of one run. Quality violations are written beside the Silver rows that pass. Telemetry can also flow through local Kafka into `data/stream`. `lakeforge product` publishes fleet vehicle activity, operations site activity, and maintenance alarm events when the quality reference checks are clean. Gold stays unfiltered. `infra/azure` can later create `lakeforge-dev-rg`, the ADLS account `lakeforgedevlake`, the Premium workspace `lakeforge-dev-dbw`, and the Key Vault `lakeforge-dev-kv`. The current check applies that module to a mocked provider. Event Hubs stays out because a Standard namespace bills for every hour it exists. `lakeforge fabric` writes `data/fabric/target.json` for workspace `lakeforge-dev-fabric` and lakehouse `lakeforge`. A Fabric capacity stays out of `infra/azure` because an F SKU bills for every hour it is running. Kubernetes stays out because the commands exit and Compose already runs PostgreSQL and Kafka. `lakeforge query` reads a published product for an outside program. `fleet.vehicle_utilization_daily` and `maintenance.failure_events` are refused.
