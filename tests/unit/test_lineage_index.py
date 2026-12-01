import json
import os
import shutil
from pathlib import Path

import pytest

from lakeforge.cli import main
from lakeforge.config import Settings
from lakeforge.lakehouse.catalog import DATASETS
from lakeforge.lakehouse.lineage import rebuild_lineage_index, run_lineage

_START = "2026-01-12T12:00:00+00:00"
_TWO_SECONDS = "2026-01-12T12:00:02+00:00"
_ROWS = {
    "sites": 2,
    "vehicles": 4,
    "telemetry_events": 97,
    "alarms": 5,
    "work_orders": 1,
}
_FULL = "a-run"
_PARTIAL = "b-run"


def test_index_lists_every_stored_run(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    _write_full(settings, _FULL)
    _write_partial(settings, _PARTIAL)

    result = rebuild_lineage_index(settings)

    document = _index(result.index_path)
    assert result.run_count == 2
    assert [run["run_id"] for run in document["runs"]] == [_FULL, _PARTIAL]
    assert result.index_path == settings.lineage_dir.resolve() / "index.json"
    full = document["runs"][0]
    stored = json.loads(
        (settings.lineage_dir / f"run_id={_FULL}" / "lineage.json").read_text(encoding="utf-8")
    )
    assert full["freshness"] == stored["freshness"]
    assert full["stages"] == stored["stages"]
    assert full["observations"] == stored["observations"]
    assert full["stream"] == stored["stream"]
    assert "edges" not in full


def test_runs_are_ordered_by_run_id(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    _write_partial(settings, _PARTIAL)
    _write_full(settings, _FULL)

    document = _index(rebuild_lineage_index(settings).index_path)

    assert [run["run_id"] for run in document["runs"]] == [_FULL, _PARTIAL]
    names = [stage["name"] for stage in document["runs"][0]["stages"]]
    assert names == ["landing", "contract", "bronze", "silver", "gold", "quality", "product"]


def test_missing_stages_stay_absent(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    _write_partial(settings, _PARTIAL)

    document = _index(rebuild_lineage_index(settings).index_path)

    by_name = {stage["name"]: stage for stage in document["runs"][0]["stages"]}
    assert by_name["landing"]["status"] == "present"
    absent = [name for name, stage in by_name.items() if stage["status"] == "absent"]
    assert absent == ["contract", "bronze", "silver", "gold", "quality", "product"]
    assert all(set(by_name[name]) == {"name", "status"} for name in absent)
    assert document["runs"][0]["observations"] == {}
    assert "failed" not in json.dumps(document)


def test_stage_durations_and_dataset_counts_are_copied(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    _write_full(settings, _FULL)

    landing = _index(rebuild_lineage_index(settings).index_path)["runs"][0]["stages"][0]

    assert landing["name"] == "landing"
    assert landing["duration_seconds"] == 2
    assert landing["rows_per_second"] == 48
    assert landing["datasets"] == _ROWS
    gold = _stage(settings, "gold")
    assert gold["duration_seconds"] == 0
    assert gold["datasets"] == {"vehicle_activity": 4, "site_activity": 2}
    assert "rows_per_second" not in gold


def test_quality_and_contract_metrics_are_copied(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    _write_full(settings, _FULL)

    observations = _index(rebuild_lineage_index(settings).index_path)["runs"][0]["observations"]

    assert observations["contract_violations"] == 0
    assert observations["telemetry_passed"] == 84
    assert observations["telemetry_violation"] == 13
    assert observations["rules"]["vehicle_id_present"] == 13


def test_malformed_lineage_record_is_rejected(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    _write_full(settings, _FULL)
    rebuild_lineage_index(settings)
    _plant(settings, "c-run", "{")

    with pytest.raises(ValueError, match="lineage record is malformed"):
        rebuild_lineage_index(settings)

    assert _index(settings.lineage_dir / "index.json")["runs"][0]["run_id"] == _FULL


def test_failed_status_is_rejected(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    _write_partial(settings, _PARTIAL)
    record_path = settings.lineage_dir / f"run_id={_PARTIAL}" / "lineage.json"
    record = json.loads(record_path.read_text(encoding="utf-8"))
    record["stages"][0]["status"] = "failed"
    record_path.write_text(json.dumps(record), encoding="utf-8")

    with pytest.raises(ValueError, match="lineage record is malformed"):
        rebuild_lineage_index(settings)

    index_path = settings.lineage_dir / "index.json"
    document = _index(index_path)
    assert "failed" not in index_path.read_text(encoding="utf-8")
    assert document["runs"][0]["stages"][0]["status"] == "present"


def test_previous_index_survives_a_failed_rebuild(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    _write_full(settings, _FULL)
    index_path = rebuild_lineage_index(settings).index_path
    previous = index_path.read_bytes()
    _plant(settings, "c-run", '{"run_id": "c-run"}')

    with pytest.raises(ValueError, match="lineage record is malformed"):
        rebuild_lineage_index(settings)

    assert index_path.read_bytes() == previous


def test_deleted_run_leaves_the_index(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    _write_full(settings, _FULL)
    _write_partial(settings, _PARTIAL)
    rebuild_lineage_index(settings)
    shutil.rmtree(settings.lineage_dir / f"run_id={_PARTIAL}")

    document = _index(rebuild_lineage_index(settings).index_path)

    assert [run["run_id"] for run in document["runs"]] == [_FULL]
    assert (settings.lineage_dir / f"run_id={_FULL}" / "lineage.json").is_file()


def test_rebuild_is_idempotent(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    _write_full(settings, _FULL)
    _write_partial(settings, _PARTIAL)

    first = rebuild_lineage_index(settings).index_path.read_bytes()
    second = rebuild_lineage_index(settings).index_path.read_bytes()
    run_lineage(settings, settings.landing_dir / f"run_id={_FULL}")
    third = (settings.lineage_dir / "index.json").read_bytes()

    assert first == second == third


def test_missing_lineage_directory_writes_an_empty_index(tmp_path: Path) -> None:
    settings = _settings(tmp_path)

    result = rebuild_lineage_index(settings)

    assert result.run_count == 0
    assert _index(result.index_path) == {"runs": []}
    assert result.index_path.parent == settings.lineage_dir.resolve()


def test_empty_lineage_directory_writes_an_empty_index(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    settings.lineage_dir.mkdir()
    (settings.lineage_dir / "notes.txt").write_text("keep", encoding="utf-8")

    result = rebuild_lineage_index(settings)

    assert result.run_count == 0
    assert _index(result.index_path) == {"runs": []}
    assert (settings.lineage_dir / "notes.txt").read_text(encoding="utf-8") == "keep"


def test_replacement_uses_a_distinct_temporary_file(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = _settings(tmp_path)
    _write_full(settings, _FULL)
    seen: list[Path] = []
    real_replace = os.replace

    def _record(source: str | os.PathLike[str], destination: str | os.PathLike[str]) -> None:
        seen.append(Path(source))
        real_replace(source, destination)

    monkeypatch.setattr(os, "replace", _record)
    first = rebuild_lineage_index(settings).index_path.read_bytes()
    second = rebuild_lineage_index(settings).index_path.read_bytes()

    assert first == second
    assert len(seen) == 2
    assert seen[0] != seen[1]
    lineage_dir = settings.lineage_dir.resolve()
    for temporary in seen:
        assert temporary.parent == lineage_dir
        assert temporary.name.startswith(".index.json.")
        assert temporary.name.endswith(".tmp")
        assert temporary.name != ".index.json.tmp"
        assert not temporary.exists()
    assert list(lineage_dir.glob(".index.json.*.tmp")) == []


def test_failed_replacement_keeps_the_previous_index(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = _settings(tmp_path)
    _write_full(settings, _FULL)
    index_path = rebuild_lineage_index(settings).index_path
    previous = index_path.read_bytes()
    seen: list[Path] = []

    def _fail_replace(source: str | os.PathLike[str], destination: str | os.PathLike[str]) -> None:
        del destination
        seen.append(Path(source))
        raise OSError("replace failed")

    monkeypatch.setattr(os, "replace", _fail_replace)

    with pytest.raises(OSError, match="replace failed"):
        rebuild_lineage_index(settings)

    assert index_path.read_bytes() == previous
    assert len(seen) == 1
    assert seen[0].parent == settings.lineage_dir.resolve()
    assert not seen[0].exists()
    assert list(settings.lineage_dir.glob(".index.json.*.tmp")) == []


def test_cli_rebuilds_the_index_without_a_landing_run(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    settings = _settings(tmp_path)
    _write_full(settings, _FULL)
    _write_partial(settings, _PARTIAL)
    shutil.rmtree(settings.lineage_dir / f"run_id={_PARTIAL}")
    monkeypatch.setenv("LAKEFORGE_LINEAGE_DIR", str(settings.lineage_dir))

    assert main(["lineage-index"]) == 0

    document = _index(settings.lineage_dir / "index.json")
    assert [run["run_id"] for run in document["runs"]] == [_FULL]


def test_lineage_command_refreshes_the_index(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    landing = tmp_path / "landing"
    lineage = tmp_path / "lineage"
    _write_landing(landing, _FULL, duration=0)
    for name, value in (
        ("LAKEFORGE_LANDING_DIR", landing),
        ("LAKEFORGE_LINEAGE_DIR", lineage),
        ("LAKEFORGE_CONTRACTS_DIR", tmp_path / "contracts"),
        ("LAKEFORGE_BRONZE_DIR", tmp_path / "bronze"),
        ("LAKEFORGE_SILVER_DIR", tmp_path / "silver"),
        ("LAKEFORGE_GOLD_DIR", tmp_path / "gold"),
        ("LAKEFORGE_QUALITY_DIR", tmp_path / "quality"),
        ("LAKEFORGE_PRODUCTS_DIR", tmp_path / "products"),
        ("LAKEFORGE_STREAM_DIR", tmp_path / "stream"),
    ):
        monkeypatch.setenv(name, str(value))

    assert main(["lineage", "--landing-run", str(landing / f"run_id={_FULL}")]) == 0

    document = _index(lineage / "index.json")
    assert document["runs"][0]["run_id"] == _FULL
    assert (lineage / f"run_id={_FULL}" / "lineage.json").is_file()


def test_index_rebuild_does_not_reference_spark() -> None:
    source = Path(rebuild_lineage_index.__code__.co_filename).read_text(encoding="utf-8")
    assert "pyspark" not in source
    assert "build_session" not in source


def _settings(root: Path) -> Settings:
    return Settings(
        _env_file=None,
        landing_dir=root / "landing",
        contracts_dir=root / "contracts",
        bronze_dir=root / "bronze",
        silver_dir=root / "silver",
        gold_dir=root / "gold",
        quality_dir=root / "quality",
        products_dir=root / "products",
        stream_dir=root / "stream",
        lineage_dir=root / "lineage",
    )


def _write_full(settings: Settings, run_id: str) -> None:
    _write_landing(settings.landing_dir, run_id, duration=2)
    _write_copy(settings.contracts_dir, run_id, contract=True)
    _write_copy(settings.bronze_dir, run_id, contract=False)
    _write_copy(settings.silver_dir, run_id, contract=False)
    _write_manifest(
        settings.gold_dir,
        run_id,
        {"vehicle_activity": {"rows": 4}, "site_activity": {"rows": 2}},
    )
    _write_quality(settings.quality_dir, run_id)
    _write_products(settings.products_dir, run_id)
    run_lineage(settings, settings.landing_dir / f"run_id={run_id}")


def _write_partial(settings: Settings, run_id: str) -> None:
    _write_landing(settings.landing_dir, run_id, duration=0)
    run_lineage(settings, settings.landing_dir / f"run_id={run_id}")


def _write_landing(landing_dir: Path, run_id: str, *, duration: int) -> None:
    run_dir = landing_dir / f"run_id={run_id}"
    run_dir.mkdir(parents=True)
    for name in DATASETS:
        (run_dir / f"{name}.jsonl").write_text("", encoding="utf-8")
    finished = _TWO_SECONDS if duration else _START
    payload = {
        "run_id": run_id,
        "started_at": _START,
        "finished_at": finished,
        "datasets": {name: {"rows": count} for name, count in _ROWS.items()},
    }
    (run_dir / "manifest.json").write_text(json.dumps(payload), encoding="utf-8")


def _write_copy(root: Path, run_id: str, *, contract: bool) -> None:
    datasets = {}
    for name, count in _ROWS.items():
        entry: dict[str, int] = {"rows": count}
        if contract:
            entry["violations"] = 0
        datasets[name] = entry
    _write_manifest(root, run_id, datasets)


def _write_quality(root: Path, run_id: str) -> None:
    run_dir = root / f"run_id={run_id}"
    run_dir.mkdir(parents=True)
    payload = {
        "landing_run_id": run_id,
        "started_at": _START,
        "finished_at": _START,
        "datasets": {
            "telemetry_passed": {"rows": 84},
            "telemetry_violation": {"rows": 13},
        },
        "rules": {"vehicle_id_present": 13},
    }
    (run_dir / "manifest.json").write_text(json.dumps(payload), encoding="utf-8")


def _write_products(root: Path, run_id: str) -> None:
    _write_manifest(
        root,
        run_id,
        {},
        products={
            "fleet.vehicle_activity": {"rows": 4},
            "operations.site_activity": {"rows": 2},
            "maintenance.alarm_events": {"rows": 5},
        },
    )


def _write_manifest(
    root: Path,
    run_id: str,
    datasets: dict[str, dict[str, int]],
    products: dict[str, dict[str, int]] | None = None,
) -> None:
    run_dir = root / f"run_id={run_id}"
    run_dir.mkdir(parents=True)
    payload: dict[str, object] = {
        "landing_run_id": run_id,
        "started_at": _START,
        "finished_at": _START,
        "datasets": datasets,
    }
    if products is not None:
        payload = {
            "landing_run_id": run_id,
            "started_at": _START,
            "finished_at": _START,
            "products": products,
        }
    (run_dir / "manifest.json").write_text(json.dumps(payload), encoding="utf-8")


def _plant(settings: Settings, run_id: str, text: str) -> None:
    run_dir = settings.lineage_dir / f"run_id={run_id}"
    run_dir.mkdir()
    (run_dir / "lineage.json").write_text(text, encoding="utf-8")


def _index(path: Path) -> dict[str, list[dict[str, object]]]:
    payload = json.loads(path.read_text(encoding="utf-8"))
    assert isinstance(payload, dict)
    return payload


def _stage(settings: Settings, name: str) -> dict[str, object]:
    document = _index(settings.lineage_dir / "index.json")
    for stage in document["runs"][0]["stages"]:
        if stage["name"] == name:
            return stage
    raise AssertionError(name)
