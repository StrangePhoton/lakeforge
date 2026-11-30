# Milestone 12: Performance benchmarks

Status: implemented.

The Fabric comparison is [Milestone 13](milestone-13.md).

`lakeforge bench` compares one unpartitioned Delta table with one partitioned by `event_date`. Both tables hold the same telemetry-shaped rows, produced in the local Spark session with `range`. The medallion tables stay unpartitioned. `tiny`, `dev`, and `large` are unchanged. The methodology is [benchmarks/methodology.md](../../benchmarks/methodology.md). The decision is in [ADR 0019](../adr/0019-benchmark-scope.md).

## Measured runs

These runs used seed 42, Spark master `local[1]`, and the filter `VEH-0002` on `2026-01-12`. The host was Windows 11 (`10.0.26300`), AMD64, 12 CPUs, 34076000256 bytes of memory, Python 3.12.15, Spark 4.2.0, and Delta 4.4.1. Durations are whole seconds from `data/benchmarks/scale=<scale>/result.json`.

| Scale | Rows | Unpartitioned write | Partitioned write | Unpartitioned query | Partitioned query | Unpartitioned files | Day files | Partition files | After compaction | Query rows |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `1m` | 1,000,000 | 7 s | 5 s | 6 s | 3 s | 1 | 2 | 14 | 7 | 7,143 |
| `10m` | 10,000,000 | 31 s | 34 s | 6 s | 4 s | 1 | 2 | 14 | 7 | 71,429 |
| `50m` | 50,000,000 | 132 s | 161 s | 6 s | 4 s | 1 | 2 | 14 | 7 | 357,143 |

The unpartitioned table was one file. The selected day held two files, so that filter did not read fewer files from the partitioned table than from the unpartitioned table. Compaction reduced the partitioned snapshot from 14 files to 7 on each scale.

`smoke` (1,024 rows) runs in the test suite. Its timings are not a published result.

## What stays out

Streaming throughput, an OLTP comparison, and a Spark cluster stay out. Generated tables stay in `data/benchmarks` and are not committed.
