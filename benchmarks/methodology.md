# Benchmark methodology

This file describes the layout experiment. It does not contain timings. Measured numbers live in `data/benchmarks/scale=<scale>/result.json` after `lakeforge bench` runs, and the README repeats only scales that were executed.

## Question

Does partitioning telemetry by `event_date` reduce the data files touched by a one-day, one-vehicle filter, and does Delta compaction reduce the file count of that partitioned table?

## What is measured

`lakeforge bench --scale <name>` builds telemetry-shaped rows in the local Spark session (`local[1]`) with `range`. The columns match the telemetry catalog, plus `event_date`. The row formula is fixed for the seed: vehicle `(id + seed) % 20`, day `id % 7`, starting at 2026-01-12. `payload_kg` is null. The same rows are written twice.

| Layout | Write |
| --- | --- |
| `unpartitioned` | One Delta table, no partition column. |
| `partitioned` | Delta table partitioned by `event_date`, written as four Spark partitions so a day can hold more than one file. |

The query on both tables is `vehicle_id = VEH-<seed % 20>` and `event_date = 2026-01-12`. The two counts must match. Table file counts are the current Delta snapshot (`numFiles`). `partitioned_files_read` is the parquet count in the `event_date=2026-01-12` directory before compaction, while those files are still the active snapshot. `unpartitioned_files_read` is the snapshot file count of the unpartitioned table. After that count, the partitioned table is compacted with Delta `OPTIMIZE`, and `optimize_files_after` is the snapshot file count. Removed files left on disk are not counted.

Durations are whole seconds from the same process clock. A step shorter than one second is recorded as 0.

## Scales

| Scale | Rows | Role |
| --- | --- | --- |
| `smoke` | 1,024 | Correctness check in the test suite. Its timings are not a benchmark result. |
| `1m` | 1,000,000 | Benchmark scale. |
| `10m` | 10,000,000 | Benchmark scale. |
| `50m` | 50,000,000 | Benchmark scale. |

`tiny`, `dev`, and `large` are generation profiles. They are not these scales. `large` stays at 13,440 clean telemetry rows.

## What the result file records

Operating system, machine, CPU count, physical memory, Python, Spark, Delta, Spark master, scale, seed, row count, the query, write and query seconds, and the file counts above. Generated tables stay under `data/benchmarks` and are not committed.

## What this experiment leaves out

The medallion tables stay unpartitioned. The run does not load PostgreSQL, does not apply the anomaly plan, and does not publish to Kafka. Streaming throughput, batch-size sweeps, and an OLTP comparison are not part of this measurement.
