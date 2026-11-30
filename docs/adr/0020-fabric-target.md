# ADR 0020: Fabric as an undeployed second target

## Status

Accepted

## Context

The lakehouse runs locally as Delta. The Azure root declares an ADLS account and a Premium Databricks workspace with no cluster. Fabric is the named second place those same tables could live. A Fabric capacity bills for every hour it is running, and this account has no subscription.

## Decision

`lakeforge fabric` reads `lineage/graph.json` and the descriptors in `products/` and writes `data/fabric/target.json`. The workspace name is `lakeforge-dev-fabric`. The lakehouse name is `lakeforge`. Each catalog stage gets an OneLake path under that lakehouse. The three products are listed with their domains. `capacity` is null and `deployed` is false. `infra/azure` does not declare `azurerm_fabric_capacity`.

The local Python commands remain the running implementation. The Databricks root remains the idle cloud declaration. OneLake paths in the target file are names, not ids from a tenant.

## Alternatives

Adding an F SKU to the Azure root would make a later apply start a bill as soon as the capacity is running. A Fabric pipeline or notebook that repeats bronze, silver, gold, and product would be a second copy of jobs the test suite already runs. Shortcuts from OneLake to the ADLS account need a live lake, which this milestone does not create.

## Consequences

- The target file can be checked without a Fabric tenant.
- A catalog or product descriptor that drifts fails the command before the output directory is created.
- A later real workspace still needs a capacity and a subscription.

## Trade-offs

The file records where the tables would sit. It does not create them, and a consumer cannot query OneLake from it.
