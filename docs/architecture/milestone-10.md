# Milestone 10: Azure security

Status: implemented.

Run lineage is [Milestone 11](milestone-11.md). Event Hubs stays out of this root. A Standard namespace is billed for every hour it exists, and local Kafka already carries `lakeforge.telemetry.events`. This page records the security settings added to the Azure root from [Milestone 9](milestone-9.md).

## What changed

| Piece | Setting |
| --- | --- |
| Lake account `lakeforgedevlake` | TLS 1.2, HTTPS only, shared access keys off |
| Provider | `storage_use_azuread = true` |
| Key Vault `lakeforge-dev-kv` | Standard, RBAC, soft-delete 7 days, purge protection off, no secret values |
| Role on the vault | `Key Vault Secrets User` for `lakeforge-dev-connector` |
| `tenant_id` | Required Entra tenant. No default. |

The provider also registers `Microsoft.KeyVault`. `terraform test` applies the root to the mocked provider. The mock supplies a vault id so the role assignment can be checked. The real `plan`, `apply`, and `destroy` commands stay idle.

## Cost

| Piece | While nothing is running |
| --- | --- |
| Key Vault with no secrets and no operations | No operations charge. |
| Disabling account keys and requiring TLS | No extra meter. |
| Event Hubs | Not created. |

The decision is in [ADR 0017](../adr/0017-azure-security.md).

## What is deliberately absent

No Event Hubs namespace, no connection string, no secret value in Terraform, no virtual network, no private endpoint, and no Log Analytics workspace.
