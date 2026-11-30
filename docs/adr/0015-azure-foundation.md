# ADR 0015: Azure foundation

## Status

Accepted

## Context

The lakehouse runs locally. Later milestones need an Azure boundary for Databricks and ADLS, then Event Hubs and security. That boundary has to exist before those services, and it has to stay cheap while no Azure login is available. An empty resource group is the boundary Azure provides at no charge. Provider 5.15 registers no resource providers unless the configuration asks it to.

## Decision

`infra/azure` is a Terraform 1.17.2 root using `hashicorp/azurerm` 5.15.0. It declares one resource group, `lakeforge-dev-rg`, in `westeurope`. The environment value accepts `dev` only. The provider sets `resource_provider_registrations` to `none` and reads `subscription_id` from a variable with no default. Tags are `project=lakeforge`, `environment=dev`, `managed_by=terraform`, and `classification=synthetic`. State stays on the local disk. `terraform.tfvars` and state files stay out of git.

The real `terraform apply` and `terraform destroy` commands are part of this root and are documented. They stay idle through the remaining milestones. Verification runs `terraform test`. The test file mocks the AzureRM provider and applies the root in memory. That apply checks the name, location, tags, and outputs, and a second run expects a non-`dev` environment to fail validation.

## Alternatives

A remote state storage account would make the foundation durable across machines. It would also be the first paid resource, and it belongs with the storage work in a later milestone. Applying to a real subscription would prove the provider credentials. This workstation has no Azure CLI login, so a live apply cannot be part of the current check. OpenTofu can read this configuration, and the project stays on Terraform because that is the tool named for this milestone.

## Consequences

- `terraform fmt`, `init`, `validate`, and `test` need no Azure credentials.
- A later real apply creates one empty resource group and no other Azure resource.
- Destroying that group later deletes every resource placed inside it.
- Event Hubs, Key Vault, and Monitor stay unregistered by this root.
- Milestone 9 extends this root with the lake resources. [ADR 0016](0016-databricks-adls.md) records them.

## Trade-offs

Mocked computed values, including the resource id, are placeholders rather than Azure resource ids. The test still locks the configuration the real apply would use. Restricting the environment to `dev` keeps this root from becoming a production landing zone. The cost is a later change when a second environment is justified. Local state is enough for one empty group. The cost is that the state file lives only on the machine that applied it.
