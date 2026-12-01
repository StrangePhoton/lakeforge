# Milestone 16: Shared Spark session in tests

Status: implemented.

The lineage run index is [Milestone 17](milestone-17.md).

Integration tests that need Spark share one session-scoped fixture in `tests/integration/conftest.py`. The smoke benchmark receives that session. Each of those tests clears active streams, the catalog cache, and temporary views before and after the test. The fixture stops the session when pytest exits.

A production command still creates a session and stops it when the caller does not pass one. `session.stop()` remains behind `if spark is None`. Passing a session does not transfer ownership.

The warehouse path and Spark configuration are fixed when the session starts. `getOrCreate` returns that session unchanged. Test tables stay on each test's temporary directory.

GitHub Actions run `46528816625` is the historical baseline: 85 passed in 984.37 seconds, job duration 17 minutes 31 seconds. A later run needs its own pass count and pytest duration before anyone compares it with that baseline. The decision is in [ADR 0023](../adr/0023-shared-test-spark-session.md).

## What stays out

No new runtime dependency. Ivy and Maven resolution stay as they are. OpenTelemetry, Prometheus, Grafana, Kubernetes, and a live Azure apply stay out.
