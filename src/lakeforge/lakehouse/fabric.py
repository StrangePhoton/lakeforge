"""Write the undeployed Fabric target from the catalog and product descriptors."""

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from lakeforge.config import Settings
from lakeforge.lakehouse.lineage import load_graph
from lakeforge.lakehouse.paths import resolve_fabric_dir

_WORKSPACE = "lakeforge-dev-fabric"
_LAKEHOUSE = "lakeforge"
_MISMATCH = "fabric target does not match the product catalog"


@dataclass(frozen=True, slots=True)
class FabricResult:
    """Outcome of one Fabric target write."""

    fabric_dir: Path


def products_catalog_dir() -> Path:
    """Return the checked-in product descriptors."""
    found = Path(__file__).resolve().parents[3] / "products"
    if not found.is_dir():
        raise ValueError(_MISMATCH)
    return found


def run_fabric(
    settings: Settings,
    *,
    catalog_directory: Path | None = None,
    products_directory: Path | None = None,
) -> FabricResult:
    """Write ``target.json``. Fabric, Spark, and Azure are not called."""
    root = resolve_fabric_dir(settings.fabric_dir)
    graph = load_graph(catalog_directory)
    products_root = products_catalog_dir() if products_directory is None else products_directory
    document = _document(graph, _load_products(products_root, graph))
    root.mkdir(parents=True, exist_ok=True)
    (root / "target.json").write_text(
        json.dumps(document, indent=2) + "\n",
        encoding="utf-8",
    )
    return FabricResult(fabric_dir=root)


def _document(graph: dict[str, Any], products: list[dict[str, str]]) -> dict[str, Any]:
    stages = graph["stages"]
    stream = graph["stream"]
    return {
        "workspace": _WORKSPACE,
        "lakehouse": _LAKEHOUSE,
        "capacity": None,
        "deployed": False,
        "stages": {
            name: {
                "datasets": datasets,
                "path": _files_path(name),
            }
            for name, datasets in stages.items()
        },
        "products": products,
        "stream": {
            "dataset": str(stream["output"]).split(".", 1)[1],
            "path": _files_path("stream"),
        },
    }


def _load_products(directory: Path, graph: dict[str, Any]) -> list[dict[str, str]]:
    expected = graph["products"]
    if not isinstance(expected, dict) or not directory.is_dir():
        raise ValueError(_MISMATCH)
    found: dict[str, str] = {}
    for path in sorted(directory.glob("*.json")):
        payload = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(payload, dict):
            raise ValueError(_MISMATCH)
        name = payload.get("name")
        domain = payload.get("domain")
        if not isinstance(name, str) or not isinstance(domain, str):
            raise ValueError(_MISMATCH)
        if path.name != f"{name}.json" or name in found:
            raise ValueError(_MISMATCH)
        found[name] = domain
    if set(found) != set(expected):
        raise ValueError(_MISMATCH)
    return [
        {"name": name, "domain": found[name], "path": _files_path(f"product/{name}")}
        for name in expected
    ]


def _files_path(suffix: str) -> str:
    return f"{_WORKSPACE}/{_LAKEHOUSE}.Lakehouse/Files/{suffix}"
