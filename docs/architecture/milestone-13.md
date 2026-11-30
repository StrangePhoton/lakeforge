# Milestone 13: Fabric comparison

Status: implemented.

The Kubernetes decision is [Milestone 14](milestone-14.md).

`lakeforge fabric` reads `lineage/graph.json` and the descriptors in `products/` and writes `data/fabric/target.json`. The workspace name is `lakeforge-dev-fabric` and the lakehouse name is `lakeforge`. Each catalog stage has an OneLake path. The products are `fleet.vehicle_activity`, `operations.site_activity`, and `maintenance.alarm_events`. `capacity` is null and `deployed` is false. The directory comes from `LAKEFORGE_FABRIC_DIR` and defaults to `data/fabric`. A path that climbs out of that directory is rejected. A catalog or product descriptor that drifts fails the command before the directory is created.

`infra/azure` does not declare `azurerm_fabric_capacity`. A Fabric capacity bills for every hour it is running, and this account has no subscription. The decision is in [ADR 0020](../adr/0020-fabric-target.md).

## What stays out

No Fabric workspace, lakehouse item, pipeline, notebook, or OneLake write. No change to the medallion, the stream, or the Databricks root. The real Azure apply stays idle.
