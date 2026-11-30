from pathlib import Path

import pytest

from lakeforge.config import Settings
from lakeforge.lakehouse.benchmark import SCALES, run_benchmark


def test_scales_are_the_named_event_counts() -> None:
    assert tuple(SCALES) == ("smoke", "1m", "10m", "50m")
    assert SCALES["smoke"] == 1_024
    assert SCALES["1m"] == 1_000_000
    assert SCALES["10m"] == 10_000_000
    assert SCALES["50m"] == 50_000_000


def test_unknown_scale_does_not_start_spark(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _refuse(**_kwargs: object) -> None:
        raise AssertionError("spark started")

    monkeypatch.setattr("lakeforge.lakehouse.benchmark.build_session", _refuse)
    settings = Settings(_env_file=None, benchmarks_dir=tmp_path / "benchmarks")

    with pytest.raises(ValueError, match="unknown benchmark scale"):
        run_benchmark(settings, "large")

    assert not (tmp_path / "benchmarks").exists()


def test_benchmarks_directory_must_stay_inside(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _refuse(**_kwargs: object) -> None:
        raise AssertionError("spark started")

    monkeypatch.setattr("lakeforge.lakehouse.benchmark.build_session", _refuse)
    settings = Settings(
        _env_file=None,
        benchmarks_dir=tmp_path / "benchmarks" / ".." / "escaped",
    )

    with pytest.raises(ValueError, match="benchmarks directory must stay inside"):
        run_benchmark(settings, "smoke")

    assert not (tmp_path / "escaped").exists()
