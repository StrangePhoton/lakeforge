# ADR 0016: Databricks and ADLS

## Status

Accepted

## Context

The local lakehouse already stores one run as Delta on disk. The Azure root from ADR 0015 is a development resource group and nothing else. A Databricks deployment needs a place to keep the lake, and that place is ADLS Gen2. New Azure Databricks workspaces have had to use the Premium tier since 1 April 2026. The Standard tier was retired on 1 October 2026. This workstation still has no Azure login, so the real apply stays idle.

## Decision

The same `infra/azure` root adds the development lake:

- Storage account `lakeforgedevlake` is `StorageV2` with hierarchical namespace, `Standard` hot `LRS`, and private nested items.
- Filesystems are `landing`, `bronze`, `silver`, `gold`, `quality`, and `products`.
- Workspace `lakeforge-dev-dbw` is Premium. Its managed resource group is `lakeforge-dev-dbw-rg`. The workspace DBFS account is `Standard_LRS`, set in `custom_parameters` because provider 5.15.0 keeps that argument there.
- Access connector `lakeforge-dev-connector` has a system-assigned identity. That identity is `Storage Blob Data Contributor` on the lake account.

The provider still registers nothing by default. It registers `Microsoft.Storage` and `Microsoft.Databricks` only. There is no cluster, SQL warehouse, virtual network, or `databricks` provider. `terraform test` applies the root to a mocked AzureRM provider. The mock supplies a storage account id and a connector principal id that match Azure's id format, because the provider checks those values while the rest of the apply is mocked.

## Alternatives

A Standard workspace would be the smaller tier. Azure no longer accepts it for a new workspace. A trial workspace expires. Unity Catalog, a storage credential, and an external location need the Databricks provider and a live workspace URL, so they wait until a login exists. Geo-redundant storage would copy the lake to a paired region. This development account stays locally redundant.

## Consequences

- A later real apply creates the account, six filesystems, the Premium workspace, the connector, and one role assignment.
- No DBU or VM charge starts until someone creates compute. The empty lake has no data charge. Hierarchical namespace can add a small metadata charge, and the managed DBFS account can hold a little workspace metadata.
- Destroying `lakeforge-dev-rg` deletes the lake resources inside it. Destroying the workspace deletes `lakeforge-dev-dbw-rg`.
- The local Python commands remain the way to run the lakehouse.

## Trade-offs

Premium is the tier Azure accepts, and it costs more per DBU once compute exists. Leaving the cluster out keeps this milestone from starting that bill. The access connector is the identity a later storage credential would use. The cost is that the workspace does not yet have a Unity Catalog external location. Mocked ids are fixed Azure-shaped strings so the provider can validate them. They are not ids from a subscription.
