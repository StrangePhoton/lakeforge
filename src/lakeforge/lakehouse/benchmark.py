"""Compare an unpartitioned telemetry layout with one partitioned by event date."""

import ctypes
import importlib.metadata
import json
import os
import platform
import shutil
import sys
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakeforge.config import Settings
from lakeforge.lakehouse.paths import resolve_benchmarks_dir
from lakeforge.lakehouse.session import build_session, default_warehouse_dir
from lakeforge.logging import duration_seconds

SCALES: dict[str, int] = {
    "smoke": 1_024,
    "1m": 1_000_000,
    "10m": 10_000_000,
    "50m": 50_000_000,
}
_VEHICLE_COUNT = 20
_DAY_COUNT = 7
_FILES_PER_DAY = 4
_BASE_DATE = date(2026, 1, 12)


class _MemoryStatus(ctypes.Structure):
    """Windows memory reading used when the host is Windows."""

    _fields_ = (
        ("dwLength", ctypes.c_ulong),
        ("dwMemoryLoad", ctypes.c_ulong),
        ("ullTotalPhys", ctypes.c_ulonglong),
        ("ullAvailPhys", ctypes.c_ulonglong),
        ("ullTotalPageFile", ctypes.c_ulonglong),
        ("ullAvailPageFile", ctypes.c_ulonglong),
        ("ullTotalVirtual", ctypes.c_ulonglong),
        ("ullAvailVirtual", ctypes.c_ulonglong),
        ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
    )


@dataclass(frozen=True, slots=True)
class BenchmarkResult:
    """Outcome of one layout comparison."""

    scale: str
    row_count: int
    result_path: Path


def physical_memory_bytes() -> int:
    """Return the installed physical memory in bytes."""
    if sys.platform == "win32":
        status = _MemoryStatus()
        status.dwLength = ctypes.sizeof(_MemoryStatus)
        if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status)) == 0:
            raise ValueError("physical memory is unavailable")
        return int(status.ullTotalPhys)
    pages = os.sysconf("SC_PHYS_PAGES")
    page_size = os.sysconf("SC_PAGE_SIZE")
    if not isinstance(pages, int) or not isinstance(page_size, int):
        raise ValueError("physical memory is unavailable")
    return pages * page_size


def run_benchmark(
    settings: Settings,
    scale: str,
    *,
    spark: SparkSession | None = None,
) -> BenchmarkResult:
    """Write both layouts, query one vehicle on one day, then compact the partitioned table."""
    row_count = _row_count(scale)
    root = resolve_benchmarks_dir(settings.benchmarks_dir)
    output = root / f"scale={scale}"
    if output.exists():
        shutil.rmtree(output)
    started_at = datetime.now(UTC)
    session = spark if spark is not None else build_session(warehouse_dir=default_warehouse_dir())
    try:
        rows = _telemetry(session, row_count, settings.seed)
        plain = output / "unpartitioned"
        partitioned = output / "partitioned"
        plain_write = _time_write(_write_plain, rows, plain)
        partitioned_write = _time_write(_write_partitioned, rows, partitioned)
        vehicle_id = f"VEH-{settings.seed % _VEHICLE_COUNT:04d}"
        plain_rows, plain_query = _time_query(session, plain, vehicle_id, _BASE_DATE)
        partitioned_rows, partitioned_query = _time_query(
            session, partitioned, vehicle_id, _BASE_DATE
        )
        if plain_rows != partitioned_rows:
            raise ValueError("partitioned query count does not match the unpartitioned query")
        plain_files = _snapshot_files(session, plain)
        day_dir = partitioned / f"event_date={_BASE_DATE.isoformat()}"
        day_files = _parquet_count(day_dir)
        files_before = _snapshot_files(session, partitioned)
        if files_before != _parquet_count(partitioned):
            raise ValueError("partitioned directory contains files outside the current snapshot")
        DeltaTable.forPath(session, partitioned.as_posix()).optimize().executeCompaction().collect()
        files_after = _snapshot_files(session, partitioned)
        finished_at = datetime.now(UTC)
        master = session.sparkContext.master
        if not isinstance(master, str) or not master:
            raise ValueError("spark master is missing")
        payload = _payload(
            scale=scale,
            row_count=row_count,
            seed=settings.seed,
            spark_master=master,
            spark_version=session.version,
            started_at=started_at,
            finished_at=finished_at,
            vehicle_id=vehicle_id,
            query_rows=plain_rows,
            plain_write=plain_write,
            partitioned_write=partitioned_write,
            plain_query=plain_query,
            partitioned_query=partitioned_query,
            plain_files=plain_files,
            partitioned_day_files=day_files,
            partitioned_files=files_before,
            files_after=files_after,
        )
    finally:
        if spark is None:
            session.stop()
    output.mkdir(parents=True, exist_ok=True)
    result_path = output / "result.json"
    result_path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    return BenchmarkResult(scale=scale, row_count=row_count, result_path=result_path)


def _row_count(scale: str) -> int:
    try:
        return SCALES[scale]
    except KeyError as exc:
        raise ValueError(f"unknown benchmark scale: {scale}") from exc


def _telemetry(spark: SparkSession, row_count: int, seed: int) -> DataFrame:
    day_index = (F.col("id") % F.lit(_DAY_COUNT)).cast("int")
    vehicle_index = ((F.col("id") + F.lit(seed)) % F.lit(_VEHICLE_COUNT)).cast("int")
    event_time = F.to_timestamp(F.date_add(F.lit(_BASE_DATE.isoformat()), day_index))
    return spark.range(row_count).select(
        F.format_string("EVT-%04d-%08d", F.lit(seed), F.col("id")).alias("event_id"),
        F.format_string("VEH-%04d", vehicle_index).alias("vehicle_id"),
        event_time.alias("event_time"),
        (event_time + F.expr("INTERVAL 1 MINUTE")).alias("received_at"),
        F.lit(45.0).alias("latitude"),
        F.lit(-90.0).alias("longitude"),
        F.lit(10.0).alias("speed_kph"),
        F.lit("working").alias("engine_state"),
        F.lit(3.5).alias("fuel_rate_lph"),
        (F.col("id") / F.lit(10.0)).alias("engine_hours"),
        F.lit(None).cast("double").alias("payload_kg"),
        F.to_date(event_time).alias("event_date"),
        (F.col("id") % F.lit(_FILES_PER_DAY)).cast("int").alias("_file"),
        F.col("id"),
    )


def _write_plain(rows: DataFrame, target: Path) -> None:
    (
        rows.drop("id", "_file")
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(target.as_posix())
    )


def _write_partitioned(rows: DataFrame, target: Path) -> None:
    (
        rows.repartition(_FILES_PER_DAY, "_file")
        .drop("id", "_file")
        .write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("event_date")
        .save(target.as_posix())
    )


def _time_write(writer: Any, rows: DataFrame, target: Path) -> int:
    started = datetime.now(UTC)
    writer(rows, target)
    return duration_seconds(started, datetime.now(UTC))


def _time_query(
    spark: SparkSession,
    table: Path,
    vehicle_id: str,
    event_day: date,
) -> tuple[int, int]:
    started = datetime.now(UTC)
    count = (
        spark.read.format("delta")
        .load(table.as_posix())
        .filter((F.col("vehicle_id") == vehicle_id) & (F.col("event_date") == F.lit(event_day)))
        .count()
    )
    return count, duration_seconds(started, datetime.now(UTC))


def _snapshot_files(spark: SparkSession, table: Path) -> int:
    detail = spark.sql(f"DESCRIBE DETAIL delta.`{table.as_posix()}`").collect()[0]
    return int(detail["numFiles"])


def _parquet_count(root: Path) -> int:
    if not root.exists():
        return 0
    return sum(
        1 for path in root.rglob("*.parquet") if path.is_file() and "_delta_log" not in path.parts
    )


def _payload(
    *,
    scale: str,
    row_count: int,
    seed: int,
    spark_master: str,
    spark_version: str,
    started_at: datetime,
    finished_at: datetime,
    vehicle_id: str,
    query_rows: int,
    plain_write: int,
    partitioned_write: int,
    plain_query: int,
    partitioned_query: int,
    plain_files: int,
    partitioned_day_files: int,
    partitioned_files: int,
    files_after: int,
) -> dict[str, Any]:
    cpu_count = os.cpu_count()
    return {
        "scale": scale,
        "row_count": row_count,
        "seed": seed,
        "spark_master": spark_master,
        "started_at": started_at.astimezone(UTC).isoformat(timespec="seconds"),
        "finished_at": finished_at.astimezone(UTC).isoformat(timespec="seconds"),
        "environment": {
            "operating_system": platform.platform(),
            "machine": platform.machine(),
            "cpu_count": 0 if cpu_count is None else cpu_count,
            "memory_bytes": physical_memory_bytes(),
            "python": platform.python_version(),
            "spark": spark_version,
            "delta": importlib.metadata.version("delta-spark"),
        },
        "query": {
            "vehicle_id": vehicle_id,
            "event_date": _BASE_DATE.isoformat(),
            "row_count": query_rows,
        },
        "unpartitioned_write_seconds": plain_write,
        "partitioned_write_seconds": partitioned_write,
        "unpartitioned_query_seconds": plain_query,
        "partitioned_query_seconds": partitioned_query,
        "unpartitioned_files_read": plain_files,
        "partitioned_files_read": partitioned_day_files,
        "partitioned_files_total": partitioned_files,
        "optimize_files_before": partitioned_files,
        "optimize_files_after": files_after,
    }
