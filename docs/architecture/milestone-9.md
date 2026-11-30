# Milestone 9: Databricks and ADLS

Status: implemented.

Azure security is [Milestone 10](milestone-10.md). This page records the lake resources. The live Azure apply stays idle, as [Milestone 8](milestone-8.md) decided.

## Resources

`infra/azure` can create these inside `lakeforge-dev-rg`:

| Resource | Name | Setting |
| --- | --- | --- |
| ADLS Gen2 account | `lakeforgedevlake` | `StorageV2`, hierarchical namespace, `Standard` hot `LRS`, private nested items |
| Filesystems | `landing`, `bronze`, `silver`, `gold`, `quality`, `products` | One filesystem per local data area |
| Databricks workspace | `lakeforge-dev-dbw` | Premium. Managed group `lakeforge-dev-dbw-rg`. DBFS account `Standard_LRS` |
| Access connector | `lakeforge-dev-connector` | System-assigned identity |
| Role assignment | on the lake account | `Storage Blob Data Contributor` for that identity |

The provider registers `Microsoft.Storage` and `Microsoft.Databricks` and no other resource providers. The workspace tier is Premium because Azure has required that tier for new workspaces since 1 April 2026.

## Checks

```powershell
terraform -chdir=infra/azure fmt -check
terraform -chdir=infra/azure init -backend=false
terraform -chdir=infra/azure validate
terraform -chdir=infra/azure test
```

`terraform test` mocks the AzureRM provider and applies this root in memory. The mock gives the storage account and the access connector Azure-shaped ids so the provider can validate the filesystem and the role assignment. The assertions cover the account, the six filesystems, the Premium workspace, the connector, and the role. A non-`dev` environment still fails validation.

`terraform plan`, `terraform apply`, and `terraform destroy` stay in the root for a later login. This milestone does not run them.

## Cost

| Piece | While nothing is running |
| --- | --- |
| Empty ADLS account and filesystems | Storage is billed per GB. An empty account has no data charge. Hierarchical namespace can add a small metadata charge. |
| Premium workspace, no cluster | No DBU and no VM charge until compute starts. The managed DBFS account can hold a little workspace metadata on `Standard_LRS`. |
| Access connector and role assignment | No charge. |

The decision is in [ADR 0016](../adr/0016-databricks-adls.md).

## What is deliberately absent

No cluster, SQL warehouse, virtual network, private endpoint, Event Hubs namespace, Key Vault, Log Analytics workspace, Unity Catalog metastore, or `databricks` provider. The local lakehouse commands stay on the workstation.
