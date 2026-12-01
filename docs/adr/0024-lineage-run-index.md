# ADR 0024: A lineage run index

## Status

Accepted

## Context

Each landing run already has `data/lineage/run_id=<id>/lineage.json`. That file repeats the manifest timestamps, row counts, contract violations, and quality counts for one run. Reading history meant opening every file. A metrics backend would chart the same numbers.

A stage is `present` when its manifest exists and `absent` when it does not. A command that fails before writing a manifest leaves the same `absent` stage as a command that was never started.

## Decision

`lakeforge lineage` still writes the per-run file, then rebuilds `index.json` in the configured lineage directory. `lakeforge lineage-index` rebuilds that file from the records already stored and does not need a landing run. The default path is `data/lineage/index.json`.

The index lists runs sorted by `run_id`. Each entry copies `run_id`, `freshness`, the seven stages, `observations`, and `stream`. Stage order is landing, contract, bronze, silver, gold, quality, product. Status stays `present` or `absent`. Durations, dataset counts, `rows_per_second`, contract violations, and quality counts are copied. Edges stay in the per-run file and in `lineage/graph.json`.

Every record is validated before the index is opened for replacement. The new document is written to a uniquely named temporary file in the lineage directory, with newline characters left as `\n`. `os.replace` then publishes that file as `index.json`. A reader of `index.json` therefore sees the previous complete document or the new complete document. That replacement is not a durability flush: the command does not call `fsync`, and a power loss can still drop the latest replacement. A malformed record, a status other than `present` or `absent`, or a failed replacement leaves the previous index bytes in place and removes the temporary file. A missing lineage directory becomes an index with an empty `runs` list. A `run_id=*` directory without `lineage.json` is not a run.

The supported writer is one process. Unique temporary names keep one rebuild from overwriting another rebuild's temporary file. They leave the publication race in place: two overlapping rebuilds can each replace `index.json`, and the last replacement remains, including a replacement built from a stale directory listing. A rebuild that read the directory before another writer finished its `lineage.json` omits that run until a later rebuild. The command does not take a lock. Spark is not started.

## Consequences

- Manifests and `lineage.json` stay authoritative. The index is a projection and can be deleted and rebuilt.
- Deleting a run directory and rebuilding removes that run. The index does not remember runs whose files are gone.
- `absent` is still not `failed`. This milestone does not record a failure stage.
- A killed writer can leave its own temporary file. The next rebuild uses a new name and does not remove the abandoned one. Readers of `index.json` see the previous complete file or the new one.

## Alternatives

SQLite or PostgreSQL would query runs, and would add a database the lineage command does not otherwise need. OpenLineage would publish a standard event, and would add a client and a collector. A short-lived command can export OpenTelemetry before it exits, and Prometheus can be fed by a push gateway. Those systems stay out because the manifests and lineage files already store the counts, and a collector, a scraper, and a dashboard are more machinery than this local history needs. The file index is enough while one operator can rebuild it and the run count fits in one JSON document.

## Trade-offs

Regenerating the whole file is simple and makes deletion visible. It rewrites every run on each update. That stays cheap while the lineage directory holds the local development history. It becomes the wrong shape when many writers append concurrently, when the file is too large to rewrite, or when a query must select runs without reading the document.
