# ADR 0024: A lineage run index

## Status

Accepted

## Context

Each landing run already has `data/lineage/run_id=<id>/lineage.json`. That file repeats the manifest timestamps, row counts, contract violations, and quality counts for one run. Reading history meant opening every file. A metrics backend would chart the same numbers.

A stage is `present` when its manifest exists and `absent` when it does not. A command that fails before writing a manifest leaves the same `absent` stage as a command that was never started.

## Decision

`lakeforge lineage` still writes the per-run file, then rebuilds `index.json` in the configured lineage directory. `lakeforge lineage-index` rebuilds that file from the records already stored and does not need a landing run. The default path is `data/lineage/index.json`.

The index lists runs sorted by `run_id`. Each entry copies `run_id`, `freshness`, the seven stages, `observations`, and `stream`. Stage order is landing, contract, bronze, silver, gold, quality, product. Status stays `present` or `absent`. Durations, dataset counts, `rows_per_second`, contract violations, and quality counts are copied. Edges stay in the per-run file and in `lineage/graph.json`.

Every record is validated before the index is opened for replacement. `os.replace` then swaps a temporary file in the same directory for `index.json`. A malformed record, a status other than `present` or `absent`, or a failed replacement leaves the previous index bytes in place. A missing lineage directory becomes an index with an empty `runs` list. A `run_id=*` directory without `lineage.json` is not a run.

The supported writer is one process. Two overlapping rebuilds can each replace a complete file; the last replacement remains. A rebuild that read the directory before another writer finished its `lineage.json` omits that run until a later rebuild. The command does not take a lock. Spark is not started.

## Consequences

- Manifests and `lineage.json` stay authoritative. The index is a projection and can be deleted and rebuilt.
- Deleting a run directory and rebuilding removes that run. The index does not remember runs whose files are gone.
- `absent` is still not `failed`. This milestone does not record a failure stage.
- A killed writer can leave `.index.json.tmp`. The next successful rebuild overwrites that temporary name. Readers of `index.json` see the previous complete file or the new one.

## Alternatives

SQLite or PostgreSQL would query runs, and would add a database the lineage command does not otherwise need. OpenLineage would publish a standard event, and would add a client and a collector. OpenTelemetry, Prometheus, and Grafana would expose the same counts to a process that stays up; these commands exit. The file index is enough while one operator can rebuild it and the run count fits in one JSON document.

## Trade-offs

Regenerating the whole file is simple and makes deletion visible. It rewrites every run on each update. That stays cheap while the lineage directory holds the local development history. It becomes the wrong shape when many writers append concurrently, when the file is too large to rewrite, or when a query must select runs without reading the document.
