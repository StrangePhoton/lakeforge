import json
from pathlib import Path

import pytest

from lakeforge.cli import main
from lakeforge.config import Settings
from lakeforge.lakehouse.catalog import DATASETS
from lakeforge.lakehouse.lineage import run_lineage
from lakeforge.lakehouse.quality import REFERENCE_RULES, TELEMETRY_RULES

_RUN_ID = "tiny-lineage"
_START = "2026-01-12T12:00:00+00:00"
_TWO_SECONDS = "2026-01-12T12:00:02+00:00"
_LANDING_ROWS = {
    "sites": 2,
    "vehicles": 4,
    "telemetry_events": 97,
    "alarms": 5,
    "work_orders": 1,
}
_TOPIC = "lakeforge.telemetry.events"


def test_lineage_records_the_tiny_run(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    _write_landing(settings.landing_dir, duration=2)
    _write_copy_stage(settings.contracts_dir, "contract")
    _write_copy_stage(settings.bronze_dir, "rows")
    _write_copy_stage(settings.silver_dir, "rows")
    _write_gold(settings.gold_dir)
    _write_quality(settings.quality_dir)
    _write_products(settings.products_dir)

    result = run_lineage(settings, settings.landing_dir / f"run_id={_RUN_ID}")

    document = json.loads((result.lineage_dir / "lineage.json").read_text(encoding="utf-8"))
    assert document["run_id"] == _RUN_ID
    assert document["freshness"] == "snapshot"
    by_name = {stage["name"]: stage for stage in document["stages"]}
    assert by_name["landing"]["datasets"] == _LANDING_ROWS
    assert by_name["landing"]["duration_seconds"] == 2
    assert by_name["landing"]["rows_per_second"] == 48
    assert "rows_per_second" not in by_name["bronze"]
    assert by_name["bronze"]["duration_seconds"] == 0
    assert by_name["gold"]["datasets"] == {"vehicle_activity": 4, "site_activity": 2}
    assert document["observations"]["contract_violations"] == 0
    assert document["observations"]["telemetry_passed"] == 84
    assert document["observations"]["telemetry_violation"] == 13
    assert document["observations"]["rules"]["vehicle_id_present"] == 13
    edges = document["edges"]
    assert {"input": "landing.telemetry_events", "output": "bronze.telemetry_events"} in edges
    assert {"input": "silver.telemetry_events", "output": "quality.telemetry_passed"} in edges
    fleet_edge = {"input": "quality.telemetry_passed", "output": "product.fleet.vehicle_activity"}
    assert fleet_edge in edges
    assert all(not edge["input"].startswith("gold.") for edge in edges)
    assert all(edge["input"] != _TOPIC for edge in edges)
    assert all(not edge["output"].startswith("stream.") for edge in edges)
    assert document["stream"] == {"status": "absent"}


def test_missing_stages_stay_absent(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    _write_landing(settings.landing_dir, duration=0)

    result = run_lineage(settings, settings.landing_dir / f"run_id={_RUN_ID}")

    document = json.loads((result.lineage_dir / "lineage.json").read_text(encoding="utf-8"))
    present = [stage["name"] for stage in document["stages"] if stage["status"] == "present"]
    absent = [stage["name"] for stage in document["stages"] if stage["status"] == "absent"]
    assert present == ["landing"]
    assert absent == ["contract", "bronze", "silver", "gold", "quality", "product"]
    assert document["observations"] == {}
    assert document["stream"]["status"] == "absent"


def test_catalog_mismatch_writes_nothing(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    _write_landing(settings.landing_dir, duration=0)
    catalog = tmp_path / "catalog"
    catalog.mkdir()
    (catalog / "graph.json").write_text(
        '{"freshness": "snapshot", "edges": []}\n',
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="lineage catalog does not match the graph"):
        run_lineage(
            settings,
            settings.landing_dir / f"run_id={_RUN_ID}",
            catalog_directory=catalog,
        )

    assert not settings.lineage_dir.exists()


def test_stream_job_stays_outside_the_landing_edges(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    _write_landing(settings.landing_dir, duration=0)
    settings.stream_dir.mkdir()
    (settings.stream_dir / "manifest.json").write_text(
        json.dumps({"topic": _TOPIC, "rows": 84}),
        encoding="utf-8",
    )

    result = run_lineage(settings, settings.landing_dir / f"run_id={_RUN_ID}")

    document = json.loads((result.lineage_dir / "lineage.json").read_text(encoding="utf-8"))
    assert document["stream"] == {
        "status": "present",
        "job": "lakeforge.stream",
        "input": _TOPIC,
        "output": "stream.telemetry_events",
        "rows": 84,
    }
    assert all(edge["input"] != _TOPIC for edge in document["edges"])
    assert all(edge["output"] != "stream.telemetry_events" for edge in document["edges"])


def test_lineage_directory_must_stay_inside(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    _write_landing(settings.landing_dir, duration=0)
    settings = Settings(
        _env_file=None,
        landing_dir=settings.landing_dir,
        lineage_dir=tmp_path / "lineage" / ".." / "escaped",
        stream_dir=settings.stream_dir,
    )

    with pytest.raises(ValueError, match="lineage directory must stay inside"):
        run_lineage(settings, settings.landing_dir / f"run_id={_RUN_ID}")

    assert not (tmp_path / "escaped").exists()


def test_cli_writes_the_lineage_record(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    landing = tmp_path / "landing"
    lineage = tmp_path / "lineage"
    stream = tmp_path / "stream"
    _write_landing(landing, duration=0)
    for name, value in (
        ("LAKEFORGE_LANDING_DIR", landing),
        ("LAKEFORGE_LINEAGE_DIR", lineage),
        ("LAKEFORGE_CONTRACTS_DIR", tmp_path / "contracts"),
        ("LAKEFORGE_BRONZE_DIR", tmp_path / "bronze"),
        ("LAKEFORGE_SILVER_DIR", tmp_path / "silver"),
        ("LAKEFORGE_GOLD_DIR", tmp_path / "gold"),
        ("LAKEFORGE_QUALITY_DIR", tmp_path / "quality"),
        ("LAKEFORGE_PRODUCTS_DIR", tmp_path / "products"),
        ("LAKEFORGE_STREAM_DIR", stream),
    ):
        monkeypatch.setenv(name, str(value))

    assert main(["lineage", "--landing-run", str(landing / f"run_id={_RUN_ID}")]) == 0
    assert (lineage / f"run_id={_RUN_ID}" / "lineage.json").is_file()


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


def _write_landing(landing_dir: Path, *, duration: int) -> None:
    run_dir = landing_dir / f"run_id={_RUN_ID}"
    run_dir.mkdir(parents=True)
    for name in DATASETS:
        (run_dir / f"{name}.jsonl").write_text("", encoding="utf-8")
    finished = _TWO_SECONDS if duration else _START
    payload = {
        "run_id": _RUN_ID,
        "started_at": _START,
        "finished_at": finished,
        "datasets": {name: {"rows": count} for name, count in _LANDING_ROWS.items()},
    }
    (run_dir / "manifest.json").write_text(json.dumps(payload), encoding="utf-8")


def _write_copy_stage(root: Path, kind: str) -> None:
    run_dir = root / f"run_id={_RUN_ID}"
    run_dir.mkdir(parents=True)
    datasets = {}
    for name, count in _LANDING_ROWS.items():
        entry: dict[str, int] = {"rows": count}
        if kind == "contract":
            entry["violations"] = 0
        datasets[name] = entry
    payload = {
        "landing_run_id": _RUN_ID,
        "started_at": _START,
        "finished_at": _START,
        "datasets": datasets,
    }
    (run_dir / "manifest.json").write_text(json.dumps(payload), encoding="utf-8")


def _write_gold(root: Path) -> None:
    run_dir = root / f"run_id={_RUN_ID}"
    run_dir.mkdir(parents=True)
    payload = {
        "landing_run_id": _RUN_ID,
        "started_at": _START,
        "finished_at": _START,
        "datasets": {"vehicle_activity": {"rows": 4}, "site_activity": {"rows": 2}},
    }
    (run_dir / "manifest.json").write_text(json.dumps(payload), encoding="utf-8")


def _write_quality(root: Path) -> None:
    run_dir = root / f"run_id={_RUN_ID}"
    run_dir.mkdir(parents=True)
    rules = {name: 0 for name in TELEMETRY_RULES + REFERENCE_RULES}
    rules["vehicle_id_present"] = 13
    payload = {
        "landing_run_id": _RUN_ID,
        "started_at": _START,
        "finished_at": _START,
        "datasets": {
            "telemetry_passed": {"rows": 84},
            "telemetry_violation": {"rows": 13},
        },
        "rules": rules,
    }
    (run_dir / "manifest.json").write_text(json.dumps(payload), encoding="utf-8")


def _write_products(root: Path) -> None:
    run_dir = root / f"run_id={_RUN_ID}"
    run_dir.mkdir(parents=True)
    payload = {
        "landing_run_id": _RUN_ID,
        "started_at": _START,
        "finished_at": _START,
        "products": {
            "fleet.vehicle_activity": {"rows": 4},
            "operations.site_activity": {"rows": 2},
            "maintenance.alarm_events": {"rows": 5},
        },
    }
    (run_dir / "manifest.json").write_text(json.dumps(payload), encoding="utf-8")
