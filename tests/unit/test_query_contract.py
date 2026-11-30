import json
from pathlib import Path

import pytest

from lakeforge.config import Settings
from lakeforge.lakehouse.query import interface_path, run_query

_ROOT = Path(__file__).resolve().parents[2]


def test_interface_names_the_published_products() -> None:
    document = json.loads(interface_path().read_text(encoding="utf-8"))
    catalog = sorted(path.stem for path in (_ROOT / "products").glob("*.json"))
    refused = {row["name"]: row["reason"] for row in document["refused"]}

    assert document["command"] == "lakeforge query --product <name> --products-run <dir>"
    assert document["products"] == [
        "fleet.vehicle_activity",
        "operations.site_activity",
        "maintenance.alarm_events",
    ]
    assert sorted(document["products"]) == catalog
    assert refused == {
        "fleet.vehicle_utilization_daily": "no daily grain",
        "maintenance.failure_events": "no failure-event product",
    }
    assert set(refused).isdisjoint(document["products"])


def test_refused_products_do_not_start_spark(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("lakeforge.lakehouse.query.build_session", _refuse_spark)
    settings = _settings(tmp_path)

    with pytest.raises(ValueError, match="no daily grain"):
        run_query(settings, "fleet.vehicle_utilization_daily", tmp_path / "products" / "run_id=x")
    with pytest.raises(ValueError, match="no failure-event product"):
        run_query(settings, "maintenance.failure_events", tmp_path / "products" / "run_id=x")

    assert not (tmp_path / "queries").exists()


def test_unknown_product_does_not_start_spark(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("lakeforge.lakehouse.query.build_session", _refuse_spark)
    settings = _settings(tmp_path)

    with pytest.raises(ValueError, match="unknown product other.metric"):
        run_query(settings, "other.metric", tmp_path / "products" / "run_id=x")

    assert not (tmp_path / "queries").exists()


def test_missing_table_does_not_start_spark(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("lakeforge.lakehouse.query.build_session", _refuse_spark)
    run = tmp_path / "products" / "run_id=tiny"
    run.mkdir(parents=True)
    (run / "manifest.json").write_text(
        json.dumps({"landing_run_id": "tiny"}) + "\n",
        encoding="utf-8",
    )
    settings = _settings(tmp_path)

    with pytest.raises(ValueError, match="missing the fleet_vehicle_activity Delta table"):
        run_query(settings, "fleet.vehicle_activity", run)

    assert not (tmp_path / "queries").exists()


def test_queries_directory_must_stay_inside(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("lakeforge.lakehouse.query.build_session", _refuse_spark)
    settings = Settings(
        _env_file=None,
        products_dir=tmp_path / "products",
        queries_dir=tmp_path / "queries" / ".." / "escaped",
    )

    with pytest.raises(ValueError, match="queries directory must stay inside"):
        run_query(settings, "fleet.vehicle_activity", tmp_path / "products" / "run_id=x")

    assert not (tmp_path / "escaped").exists()


def _settings(tmp_path: Path) -> Settings:
    return Settings(
        _env_file=None,
        products_dir=tmp_path / "products",
        queries_dir=tmp_path / "queries",
    )


def _refuse_spark(*_args: object, **_kwargs: object) -> None:
    raise AssertionError("spark started")
