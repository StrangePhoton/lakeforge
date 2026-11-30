# ADR 0019: Benchmark the telemetry layout on one local session

## Status

Accepted

## Context

The medallion writes Delta tables without a partition column, on a local Spark session limited to one core. `large` is a 13,440-row development profile. The performance milestone asks for reproducible runs at 1 million, 10 million, and 50 million events, and it forbids publishing a number that was not measured. A full medallion pass through PostgreSQL at those sizes is a different workload, and this machine is not a cluster.

## Decision

`lakeforge bench` writes telemetry-shaped rows with Spark `range` and compares an unpartitioned Delta table with one partitioned by `event_date`. It then compacts the partitioned table. The session stays `local[1]`. Scales are `smoke` (1,024 rows, for the test suite), `1m`, `10m`, and `50m`. A scale that is not executed is reported as not run. `smoke` timings are not published as benchmark results. `tiny`, `dev`, and `large` are unchanged, and the medallion writers stay unpartitioned. Tables go to `data/benchmarks`, which is gitignored. The methodology is `benchmarks/methodology.md`.

## Alternatives

Partitioning Bronze itself would change every existing snapshot to answer a measurement question. Running the million-row scales through PostgreSQL and the anomaly plan would time the operational extract rather than the lake layout. Raising Spark to every core would make the numbers describe a different session from the one the medallion uses.

## Consequences

- The published seconds describe this host, `local[1]`, Spark 4.2.0, and Delta 4.4.1.
- File counts are parquet files on disk. They are the layout the filter can prune, measured before compaction.
- A 10 million or 50 million run happens only when the previous scale finished and the disk can hold it.

## Trade-offs

One layout question is small enough to rerun. It does not describe streaming throughput or a multi-node cluster. Whole-second durations hide a step that finishes in under a second, which is recorded as 0 rather than a fraction.
