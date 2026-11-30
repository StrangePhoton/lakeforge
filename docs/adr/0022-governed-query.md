# ADR 0022: A governed product read

## Status

Accepted

## Context

ForgeFlow is a separate project. LakeForge has three published products: `fleet.vehicle_activity`, `operations.site_activity`, and `maintenance.alarm_events`. An outside program needs a way to read one of those snapshots. The names `fleet.vehicle_utilization_daily` and `maintenance.failure_events` are not in the catalog. A process that stayed running would reopen the Kubernetes decision.

## Decision

`lakeforge query --product <name> --products-run <dir>` reads one product run that already has its Delta table and `manifest.json`. It writes `data/queries/run_id=<id>/<product>.json` with the descriptor columns and the rows. Columns outside the descriptor are left out. Gold and the stream table are not inputs.

`forgeflow/interface.json` names the command, the three products, and the two refused names. A refused name or an unknown name fails before Spark starts. LakeForge does not import ForgeFlow.

## Alternatives

An MCP server would be a process that stays up, which this repository declined for Kubernetes. Adding a daily utilization product would invent a grain the generator does not have. Letting the caller pass SQL would turn the command into a second query engine.

## Consequences

- Another repository can shell out to the command and read the JSON file.
- A product that was not published cannot be queried.
- The interface file and the product descriptors have to name the same products.

## Trade-offs

The read is a local file, so it needs the product run on disk and it does not serve concurrent callers. A later service can wrap the same file.
