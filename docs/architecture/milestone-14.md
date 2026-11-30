# Milestone 14: Kubernetes decision

Status: implemented.

The ForgeFlow boundary is [Milestone 15](milestone-15.md).

Kubernetes is not the runtime. The commands exit when they finish. PostgreSQL and Kafka run from `docker-compose.yml`. Spark stays `local[1]`. `platform/runtime.json` records those facts and sets `kubernetes` to false. A unit test compares that file with the Compose service names and rejects a Helm chart, a Kubernetes manifest, or `azurerm_kubernetes` under `infra/`.

The decision is in [ADR 0021](../adr/0021-kubernetes-decision.md).

## What stays out

No cluster, Helm chart, Kind, Minikube, or AKS. Compose, the Spark session, and the medallion stay as they are. A governed query service, which would reopen this decision, waits for ForgeFlow. OpenTelemetry, Prometheus, and Grafana stay planned.
