import json
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from lakeforge.config import Settings
from lakeforge.lakehouse.benchmark import run_benchmark

pytestmark = pytest.mark.spark

_SECONDS = (
    "unpartitioned_write_seconds",
    "partitioned_write_seconds",
    "unpartitioned_query_seconds",
    "partitioned_query_seconds",
)


def test_smoke_compares_the_two_layouts(spark_session: SparkSession, tmp_path: Path) -> None:
    settings = Settings(_env_file=None, benchmarks_dir=tmp_path / "benchmarks", seed=42)

    result = run_benchmark(settings, "smoke", spark=spark_session)
    assert SparkSession.getActiveSession() is spark_session

    document = json.loads(result.result_path.read_text(encoding="utf-8"))
    assert document["scale"] == "smoke"
    assert document["row_count"] == 1024
    assert document["seed"] == 42
    assert document["spark_master"] == "local[1]"
    assert document["query"]["row_count"] > 0
    assert document["query"]["event_date"] == "2026-01-12"
    assert document["query"]["vehicle_id"] == "VEH-0002"
    environment = document["environment"]
    assert environment["spark"] == "4.2.0"
    assert environment["delta"] == "4.4.1"
    assert environment["python"]
    assert environment["operating_system"]
    assert environment["cpu_count"] > 0
    assert environment["memory_bytes"] > 0
    for name in _SECONDS:
        assert isinstance(document[name], int)
        assert document[name] >= 0
    assert document["unpartitioned_files_read"] >= 1
    assert document["partitioned_files_read"] >= 1
    assert document["partitioned_files_read"] < document["partitioned_files_total"]
    assert document["optimize_files_before"] == document["partitioned_files_total"]
    assert isinstance(document["optimize_files_after"], int)
    assert document["optimize_files_after"] >= 1
