# ADR 0023: One Spark session for the integration suite

## Status

Accepted

## Context

Each Spark integration module built a session and stopped it. `build_session` uses `getOrCreate`, so the next module launched a new JVM. On GitHub Actions run `46528816625` the suite was 85 passed in 984.37 seconds, inside a job of 17 minutes 31 seconds. That pair is a historical baseline, not a controlled benchmark. Later jobs on the same workflow have finished in 12 minutes 35 seconds and 17 minutes 33 seconds.

A command that receives a session already leaves it running. A command that does not receive one still creates a session and stops it.

## Decision

The integration suite uses one session-scoped Spark session. Bronze, contract, medallion, quality, product, stream, and the smoke benchmark receive that session. Before and after each of those tests, active streams are stopped, the catalog cache is cleared, and temporary views are dropped. The fixture stops the session when the pytest process ends.

Production commands keep their current lifecycle. `session.stop()` stays behind `if spark is None`.

## Consequences

- The warehouse directory and the Spark configuration are the ones from the first `build_session`. A later call does not change them.
- Tables under test stay on the test's temporary path. The suite does not use catalog tables.
- A test that stops the shared session fails the following check, because `SparkSession.getActiveSession()` is no longer that session.
- This change does not publish a speedup. A later Actions run can be compared with 984.37 seconds only when the pass count is recorded beside it.

## Trade-offs

One JVM removes repeated startup and also shares the process. Path-per-test and the cache clear are the isolation. A catalog table created by a future test would be visible to the next test unless that test drops it.
