# ADR 0021: Kubernetes is not the runtime

## Status

Accepted

## Context

LakeForge commands start, write their output, and exit. PostgreSQL 17.11 and Kafka 4.4.0 already run from Docker Compose, and both services have health checks. Spark is a local session on `local[1]`. The repository has no API, ingestion service, query service, or metrics process that stays running. An AKS node pool would bill, and this account has no subscription.

## Decision

Kubernetes is not introduced. `platform/runtime.json` records the runtime that exists: Compose services `postgres` and `kafka`, Spark master `local[1]`, and `kubernetes` set to false. A test fails when the Compose service names drift from that file, and when `infra/` gains a Helm chart, a Kubernetes manifest, or `azurerm_kubernetes`.

A governed query service is the first workload that would reopen this decision. This milestone does not build that service.

## Alternatives

Moving PostgreSQL and Kafka onto a cluster would replace two Compose services with the same two containers. Putting the local Spark session on Kubernetes would add a cluster for a one-core process. Installing Kind or Minikube on the workstation would exercise manifests that no LakeForge process uses.

## Consequences

- Local development stays `docker compose` plus the Python commands.
- `infra/azure` keeps `azurerm_kubernetes` off the root.
- A later service has to justify a cluster on its own, with health checks, resource limits, and a deployment strategy.

## Trade-offs

The repository can be reviewed without a cluster, and it cannot show a Kubernetes rollout. That demonstration waits for a process that stays up.
