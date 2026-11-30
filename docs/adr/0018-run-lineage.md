# ADR 0018: Run lineage from existing manifests

## Status

Accepted

## Context

Each command already writes a manifest with timestamps and row counts, and the process log is already one JSON object per line. Nothing records which dataset was produced from which dataset, or gathers one landing run's stage durations and quality counts into a single file. A metrics backend, a dashboard, and a trace collector would observe a workload that already records those facts on disk.

## Decision

`lakeforge lineage` reads the manifests for one landing run and writes `data/lineage/run_id=<id>/lineage.json`. The checked-in catalog `lineage/graph.json` is the graph. The command rejects a catalog that does not match the edges this pipeline produces, and it does that before creating the output directory. A stage is present only when its manifest exists. Gold is not an input of the products. The stream job, from `lakeforge.telemetry.events` to `stream.telemetry_events`, is recorded only when `data/stream/manifest.json` exists, and it is not an edge of the landing run.

Finished log lines include `duration_seconds`, computed from the same start and finish timestamps as the manifest. Telemetry throughput is whole rows per second, and a stage that finishes in under one second omits it. Freshness stays `snapshot`.

Prometheus, Grafana, and an OpenTelemetry collector stay planned. This command does not start Spark and does not call Azure.

## Alternatives

Emitting OpenLineage events would use a published schema, and it would also take a client library and a collector for a document this repository can check itself. Adding Prometheus and Grafana would show the same counts that the manifests already store, without a test that reads the dashboard. Wrapping every command so it writes the lineage file itself would put a new writer on the medallion path. The reader command leaves those commands on their current path.

## Consequences

- A failed command that never writes a manifest is recorded as an absent stage.
- The lineage file repeats counts. It does not recompute them.
- The catalog and the code must name the same edges. A drift fails the command.

## Trade-offs

The record is local JSON, so it can be read without a service and it cannot be queried across runs. A later consumer can translate the file. Until then, the catalog is the lineage contract for this repository.
