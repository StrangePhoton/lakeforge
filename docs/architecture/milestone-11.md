# Milestone 11: Observability and lineage

Status: implemented.

The run index is [Milestone 17](milestone-17.md). Layout benchmarks are [Milestone 12](milestone-12.md). `lakeforge lineage --landing-run <dir>` reads the manifests that already exist and writes `data/lineage/run_id=<id>/lineage.json`. The directory comes from `LAKEFORGE_LINEAGE_DIR` and defaults to `data/lineage`. A path that climbs out of that directory is rejected.

## What the file records

| Field | Source |
| --- | --- |
| Stages landing, contract, bronze, silver, gold, quality, product | Present when `manifest.json` exists, otherwise absent |
| `started_at`, `finished_at`, `duration_seconds` | The stage manifest |
| Dataset row counts | The stage manifest |
| Edges | `lineage/graph.json`, checked against the pipeline before the output directory is created |
| Contract violation count, quality rule counts, passed and violation rows | The contract and quality manifests |
| Telemetry rows per second | Included when the stage duration is at least one second |
| Stream job | `data/stream/manifest.json` when that file exists. It is not a landing-run edge |

Freshness is `snapshot`. Gold does not feed the products. The command does not start Spark.

Finished log lines for these stages include `duration_seconds` from the same two timestamps.

## What stays out

Prometheus, Grafana, and an OpenTelemetry collector stay planned. There is no Log Analytics workspace and no change to `infra/azure`. Event Hubs stays out. There is no retry count, because these commands do not retry, and there is no freshness SLA.

The decision is in [ADR 0018](../adr/0018-run-lineage.md).
