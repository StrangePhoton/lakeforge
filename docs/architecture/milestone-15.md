# Milestone 15: ForgeFlow boundary

Status: implemented.

The shared Spark test session is [Milestone 16](milestone-16.md).

`lakeforge query --product <name> --products-run <dir>` reads one published product and writes `data/queries/run_id=<id>/<product>.json`. The file carries the product name, the run id, the descriptor columns, and the rows. The products are `fleet.vehicle_activity`, `operations.site_activity`, and `maintenance.alarm_events`. `fleet.vehicle_utilization_daily` is refused because there is no daily grain. `maintenance.failure_events` is refused because that product is not published. A refused name, an unknown name, a missing table, and a path that climbs out of the queries directory fail before the output directory is created. The directory comes from `LAKEFORGE_QUERIES_DIR` and defaults to `data/queries`.

`forgeflow/interface.json` is the contract an outside program can read. LakeForge does not import ForgeFlow. The command exits when the file is written. The decision is in [ADR 0022](../adr/0022-governed-query.md).

## What stays out

No MCP server and no process that stays running. No new product and no change to `lakeforge product`. OpenTelemetry, Prometheus, and Grafana stay planned.
