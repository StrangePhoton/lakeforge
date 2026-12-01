# Milestone 17: Historical run observability

Status: implemented.

The shared Spark test session is [Milestone 16](milestone-16.md). `lakeforge lineage --landing-run <dir>` still writes `data/lineage/run_id=<id>/lineage.json` from the manifests, then rebuilds the run index. `lakeforge lineage-index` rebuilds the index from those files and does not read a landing run. The directory comes from `LAKEFORGE_LINEAGE_DIR` and defaults to `data/lineage`. The index path is `index.json` inside that directory.

## What the index copies

| Field | Source |
| --- | --- |
| `run_id`, `freshness` | The per-run lineage file |
| Stage `status` | `present` or `absent`, copied |
| `started_at`, `finished_at`, `duration_seconds`, dataset counts, `rows_per_second` | The present stage in that file |
| `contract_violations`, quality row counts, rule counts | `observations` in that file |
| Stream job | `stream` in that file |

Runs are sorted by `run_id`. Stages stay in pipeline order. The JSON is written with sorted keys and a trailing newline. Edges are not repeated; they remain in each lineage file and in `lineage/graph.json`.

The command reads the lineage files, validates them, and then replaces `index.json` with `os.replace`. Validation or replacement failure leaves the previous index in place. Rebuilding after a run directory is removed drops that run. An empty lineage directory writes `{"runs": []}`. Spark is not started. No package was added.

## Failure status

`absent` means the stage manifest was not there when the lineage file was written. It does not mean the stage failed. A crash that writes no manifest is still indistinguishable from a stage that was never started. The index does not invent a `failed` status. Recording failure would require the stage command to write that fact before it exits, and that change is not part of this milestone.

## Writer model

One writer is the supported model. Concurrent rebuilds replace complete files, and the last replacement remains. A rebuild that starts before another `lineage.json` is visible omits that run until the index is rebuilt again. There is no lock.

The decision is in [ADR 0024](../adr/0024-lineage-run-index.md).

## What stays out

No change to medallion processing, contracts, product publication, or `lakeforge query`. OpenTelemetry, Prometheus, Grafana, OpenLineage, Kubernetes, and a live Azure apply stay out.
