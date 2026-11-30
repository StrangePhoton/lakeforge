# Milestone 8: Terraform Azure foundation

Status: implemented.

The Databricks and ADLS deployment is [Milestone 9](milestone-9.md). This page records the resource group.

This milestone adds one Terraform root for a development Azure resource group. The lakehouse commands stay local. A real Azure login is not part of the current workflow, so the real apply stays idle. The check that runs applies the same module to Terraform's mocked Azure provider.

## Layout

```
infra/azure/
    versions.tf
    main.tf
    variables.tf
    outputs.tf
    terraform.tfvars.example
    .terraform.lock.hcl
    tests/foundation.tftest.hcl
```

The root pins Terraform 1.17.2 and `hashicorp/azurerm` 5.15.0. The only resource is `azurerm_resource_group.lake`. Its name is `lakeforge-dev-rg`, its default location is `westeurope`, and the environment variable accepts `dev` only. `subscription_id` has no default. The provider registers no resource providers.

## Checks

From the repository root, with Terraform 1.17.2 on `PATH`:

```powershell
terraform -chdir=infra/azure fmt -check
terraform -chdir=infra/azure init -backend=false
terraform -chdir=infra/azure validate
terraform -chdir=infra/azure test
```

`terraform test` loads `tests/foundation.tftest.hcl`. That file sets `mock_provider "azurerm"` and runs `command = apply`. Terraform keeps the result in memory. The assertions require the name `lakeforge-dev-rg`, location `westeurope`, the four foundation tags, and the three outputs. A second run plans `environment = "prod"` and expects the variable validation to fail.

## Real apply, left idle

Copy `terraform.tfvars.example` to `terraform.tfvars` and replace the subscription when an Azure login exists. These commands are the live path. They are not part of the current checks:

```powershell
terraform -chdir=infra/azure plan
terraform -chdir=infra/azure apply
terraform -chdir=infra/azure destroy
```

`apply` creates the group. Milestone 9 places the lake resources in it. `destroy` deletes the group and anything inside it. State stays in a local `terraform.tfstate`, which is gitignored.

## Cost

| Action | Charge |
| --- | --- |
| `fmt`, `init`, `validate`, and `test` | None. Provider download uses the network only. |
| The resource group | None. Milestone 9 records the cost of the lake resources in this root. |
| `destroy` | Removes that group. |

The decision is in [ADR 0015](../adr/0015-azure-foundation.md).

## What is deliberately absent

No storage account, remote backend, Databricks workspace, ADLS filesystem, Event Hubs namespace, Key Vault, virtual network, Log Analytics workspace, or live `terraform apply` during this milestone.
