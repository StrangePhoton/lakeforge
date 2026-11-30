import json
import logging
from datetime import UTC, datetime

import pytest

from lakeforge.logging import configure_logging, duration_seconds


def test_log_record_is_one_json_object(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging("INFO")
    logging.getLogger("lakeforge.ingest").info(
        "extract completed",
        extra={"run_id": "run-1", "dataset": "telemetry_events", "row_count": 96},
    )

    output = capsys.readouterr().out.strip().splitlines()
    assert len(output) == 1
    payload = json.loads(output[0])
    assert payload["level"] == "INFO"
    assert payload["logger"] == "lakeforge.ingest"
    assert payload["message"] == "extract completed"
    assert payload["run_id"] == "run-1"
    assert payload["dataset"] == "telemetry_events"
    assert payload["row_count"] == 96
    assert "timestamp" in payload


def test_duration_seconds_uses_the_manifest_timestamps() -> None:
    started = datetime(2026, 1, 12, 12, 0, tzinfo=UTC)
    finished = datetime(2026, 1, 12, 12, 0, 2, tzinfo=UTC)

    assert duration_seconds(started, finished) == 2
    assert duration_seconds(started, started) == 0


def test_debug_records_are_omitted_at_info(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging("INFO")
    logging.getLogger("lakeforge.ingest").debug("hidden detail")

    assert capsys.readouterr().out == ""
