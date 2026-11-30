import json
from pathlib import Path

import pytest

from lakeforge.cli import main
from lakeforge.config import Settings
from lakeforge.lakehouse.fabric import run_fabric
from lakeforge.lakehouse.lineage import load_graph

_WORKSPACE = "lakeforge-dev-fabric"
_LAKEHOUSE = "lakeforge.Lakehouse"
_PRODUCTS = (
    "fleet.vehicle_activity",
    "operations.site_activity",
    "maintenance.alarm_events",
)


def test_fabric_target_maps_the_catalog(tmp_path: Path) -> None:
    settings = Settings(_env_file=None, fabric_dir=tmp_path / "fabric")

    result = run_fabric(settings)

    document = json.loads((result.fabric_dir / "target.json").read_text(encoding="utf-8"))
    graph = load_graph()
    assert document["workspace"] == _WORKSPACE
    assert document["lakehouse"] == "lakeforge"
    assert document["capacity"] is None
    assert document["deployed"] is False
    assert "capacity_id" not in document
    assert set(document["stages"]) == set(graph["stages"])
    for name, stage in document["stages"].items():
        assert stage["datasets"] == graph["stages"][name]
        assert stage["path"] == f"{_WORKSPACE}/{_LAKEHOUSE}/Files/{name}"
    assert [item["name"] for item in document["products"]] == list(_PRODUCTS)
    assert [item["domain"] for item in document["products"]] == [
        "fleet",
        "operations",
        "maintenance",
    ]
    for item in document["products"]:
        assert item["path"] == f"{_WORKSPACE}/{_LAKEHOUSE}/Files/product/{item['name']}"
    assert document["stream"] == {
        "dataset": "telemetry_events",
        "path": f"{_WORKSPACE}/{_LAKEHOUSE}/Files/stream",
    }


def test_cli_writes_the_fabric_target(tmp_path: Path) -> None:
    code = main(["fabric", "--fabric-dir", str(tmp_path / "fabric")])

    assert code == 0
    document = json.loads((tmp_path / "fabric" / "target.json").read_text(encoding="utf-8"))
    assert document["deployed"] is False
    assert document["capacity"] is None


def test_product_catalog_mismatch_writes_nothing(tmp_path: Path) -> None:
    products = tmp_path / "products"
    products.mkdir()
    (products / "fleet.vehicle_activity.json").write_text(
        json.dumps({"name": "fleet.vehicle_activity", "domain": "fleet"}),
        encoding="utf-8",
    )
    settings = Settings(_env_file=None, fabric_dir=tmp_path / "fabric")

    with pytest.raises(ValueError, match="fabric target does not match the product catalog"):
        run_fabric(settings, products_directory=products)

    assert not (tmp_path / "fabric").exists()


def test_catalog_mismatch_writes_nothing(tmp_path: Path) -> None:
    catalog = tmp_path / "catalog"
    catalog.mkdir()
    (catalog / "graph.json").write_text("{}\n", encoding="utf-8")
    settings = Settings(_env_file=None, fabric_dir=tmp_path / "fabric")

    with pytest.raises(ValueError, match="lineage catalog does not match the graph"):
        run_fabric(settings, catalog_directory=catalog)

    assert not (tmp_path / "fabric").exists()


def test_fabric_directory_must_stay_inside(tmp_path: Path) -> None:
    settings = Settings(
        _env_file=None,
        fabric_dir=tmp_path / "fabric" / ".." / "escaped",
    )

    with pytest.raises(ValueError, match="fabric directory must stay inside"):
        run_fabric(settings)

    assert not (tmp_path / "escaped").exists()
