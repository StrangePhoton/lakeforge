# ADR 0017: Azure security without Event Hubs

## Status

Accepted

## Context

The Azure root can describe a resource group, an ADLS Gen2 account, and a Premium Databricks workspace. The lake account still accepted storage account keys, and the root had no place for a secret other than Terraform state or git. Event Hubs is the Azure service that speaks the Kafka protocol. A Standard namespace is billed for every hour it exists, including hours with no messages. This repository is an individual open-source project, and that meter is the wrong trade for a portfolio sample that already has a local Kafka broker.

## Decision

Event Hubs is not part of `infra/azure`. Local Kafka remains the telemetry stream. The topic name stays `lakeforge.telemetry.events`.

The lake account requires TLS 1.2, HTTPS only, and disables shared access keys. The AzureRM provider sets `storage_use_azuread`, so a later apply of the filesystems uses the caller's Entra identity instead of an account key.

`lakeforge-dev-kv` is a standard Key Vault with RBAC, a seven-day soft-delete window, and purge protection off. The vault contains no secret resources and no secret values. The Databricks access connector, which already has `Storage Blob Data Contributor` on the lake, is the vault's `Key Vault Secrets User`. The vault's tenant is `tenant_id`, which has no default. The provider registers `Microsoft.KeyVault` and still registers nothing else on its own.

## Alternatives

Putting Event Hubs in the root and leaving apply idle would show the Kafka endpoint without spending money until someone applied it. A later apply by a reader of this repository would start the hourly meter. A Basic namespace is cheaper and does not speak Kafka, so it would not replace the local broker. An empty Key Vault with access policies would work, and RBAC is the authorization model this root already uses for storage. Storing a placeholder secret would put a value in Terraform state for no caller to read.

## Consequences

- `terraform test` still needs no subscription and creates no Azure resources.
- A later apply of this root still has no Event Hubs charge.
- The vault costs nothing while it stores no secrets and serves no operations. Soft-deleted secrets, once someone adds them, remain recoverable for seven days.
- The identity that runs a later apply needs permission to create filesystems with Entra, because the account keys are disabled.

## Trade-offs

Leaving Event Hubs out keeps the sample from billing a reader who applies the root and forgets to destroy it. The cost is that the Azure stream exists only as this decision, while the working stream is the local broker. A vault with no secrets is a boundary, not a demonstration of secret rotation. The role assignment records who may read a secret when one is added later.
