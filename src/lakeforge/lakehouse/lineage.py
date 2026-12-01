"""Write the lineage record for one landing run from the manifests already stored."""

import json
import os
import re
import tempfile
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

from lakeforge.config import Settings
from lakeforge.ingest.landing import read_manifest
from lakeforge.lakehouse.catalog import DATASETS, GOLD_TABLES
from lakeforge.lakehouse.paths import resolve_landing_run, resolve_lineage_dir, resolve_stream_dir
from lakeforge.logging import duration_seconds

_FRESHNESS = "snapshot"
_STREAM_JOB = "lakeforge.stream"
_STREAM_INPUT = "lakeforge.telemetry.events"
_STREAM_OUTPUT = "stream.telemetry_events"
_QUALITY_DATASETS = ("telemetry_passed", "telemetry_violation")
_PRODUCT_INPUTS: tuple[tuple[str, tuple[str, ...]], ...] = (
    (
        "fleet.vehicle_activity",
        (
            "silver.vehicles",
            "quality.telemetry_passed",
            "silver.alarms",
            "silver.work_orders",
        ),
    ),
    (
        "operations.site_activity",
        (
            "silver.sites",
            "silver.vehicles",
            "quality.telemetry_passed",
            "silver.alarms",
            "silver.work_orders",
        ),
    ),
    ("maintenance.alarm_events", ("silver.alarms",)),
)
_GOLD_INPUTS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("vehicle_activity", ("vehicles", "telemetry_events", "alarms", "work_orders")),
    ("site_activity", ("sites", "vehicles", "telemetry_events", "alarms", "work_orders")),
)
_QUALITY_INPUTS = ("telemetry_events", "vehicles")
_TELEMETRY_COUNT = {
    "landing": "telemetry_events",
    "contract": "telemetry_events",
    "bronze": "telemetry_events",
    "silver": "telemetry_events",
    "quality": "telemetry_passed",
}
_MISMATCH = "lineage catalog does not match the graph"
_MALFORMED = "lineage record is malformed"
_INDEX_NAME = "index.json"
_RECORD_NAME = "lineage.json"
_RUN_DIRECTORY = re.compile(r"^run_id=([A-Za-z0-9_-]+)$")
_RECORD_FIELDS = {"run_id", "freshness", "stages", "edges", "observations", "stream"}
_RECORD_REQUIRED = {"run_id", "freshness", "stages", "observations", "stream"}
_STAGE_STATUSES = {"present", "absent"}
_PRESENT_FIELDS = {
    "name",
    "status",
    "started_at",
    "finished_at",
    "duration_seconds",
    "datasets",
    "rows_per_second",
}
_PRESENT_REQUIRED = {
    "name",
    "status",
    "started_at",
    "finished_at",
    "duration_seconds",
    "datasets",
}
_OBSERVATION_FIELDS = {
    "contract_violations",
    "telemetry_passed",
    "telemetry_violation",
    "rules",
}
_QUALITY_OBSERVATIONS = ("telemetry_passed", "telemetry_violation", "rules")
_STREAM_PRESENT = {"status", "job", "input", "output", "rows"}


@dataclass(frozen=True, slots=True)
class LineageResult:
    """Outcome of one lineage record."""

    landing_run_id: str
    lineage_dir: Path


@dataclass(frozen=True, slots=True)
class LineageIndexResult:
    """Outcome of one rebuilt lineage index."""

    lineage_dir: Path
    index_path: Path
    run_count: int


def catalog_dir() -> Path:
    """Return the checked-in lineage catalog."""
    found = Path(__file__).resolve().parents[3] / "lineage"
    if not (found / "graph.json").is_file():
        raise ValueError("lineage catalog is missing")
    return found


def stage_datasets() -> dict[str, tuple[str, ...]]:
    """Return the dataset names each stage writes."""
    products = tuple(name for name, _inputs in _PRODUCT_INPUTS)
    return {
        "landing": DATASETS,
        "contract": DATASETS,
        "bronze": DATASETS,
        "silver": DATASETS,
        "gold": GOLD_TABLES,
        "quality": _QUALITY_DATASETS,
        "product": products,
    }


def expected_edges() -> list[dict[str, str]]:
    """Return the dataset edges this repository produces."""
    edges: list[dict[str, str]] = []
    for name in DATASETS:
        edges.append({"input": f"landing.{name}", "output": f"bronze.{name}"})
    for name in DATASETS:
        edges.append({"input": f"bronze.{name}", "output": f"silver.{name}"})
    for table, inputs in _GOLD_INPUTS:
        for name in inputs:
            edges.append({"input": f"silver.{name}", "output": f"gold.{table}"})
    for name in _QUALITY_INPUTS:
        edges.append({"input": f"silver.{name}", "output": "quality.telemetry_passed"})
        edges.append({"input": f"silver.{name}", "output": "quality.telemetry_violation"})
    for product, inputs in _PRODUCT_INPUTS:
        for item in inputs:
            edges.append({"input": item, "output": f"product.{product}"})
    return edges


def load_graph(directory: Path | None = None) -> dict[str, Any]:
    """Load the lineage catalog and reject a graph this pipeline does not produce."""
    root = catalog_dir() if directory is None else directory
    path = root / "graph.json"
    if not path.is_file():
        raise ValueError("lineage catalog is missing")
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise ValueError(_MISMATCH)
    _require_graph(payload)
    return payload


def run_lineage(
    settings: Settings,
    landing_run: Path,
    *,
    catalog_directory: Path | None = None,
) -> LineageResult:
    """Write ``lineage.json`` for one landing run. Spark is not started."""
    landing_dir = resolve_landing_run(settings.landing_dir, landing_run)
    lineage_root = resolve_lineage_dir(settings.lineage_dir)
    graph = load_graph(catalog_directory)
    landing_manifest = read_manifest(landing_dir / "manifest.json")
    run_id = _landing_run_id(landing_manifest, landing_dir)
    manifests = {
        name: _manifest_for(name, settings, landing_dir, run_id, landing_manifest)
        for name in stage_datasets()
    }
    stages = [
        _stage(name, datasets, manifests[name]) for name, datasets in stage_datasets().items()
    ]
    observations = _observations(manifests)
    stream = _stream(resolve_stream_dir(settings.stream_dir), graph)
    output = lineage_root / landing_dir.name
    output.mkdir(parents=True, exist_ok=True)
    document = {
        "run_id": run_id,
        "freshness": graph["freshness"],
        "stages": stages,
        "edges": graph["edges"],
        "observations": observations,
        "stream": stream,
    }
    (output / "lineage.json").write_text(
        json.dumps(document, indent=2) + "\n",
        encoding="utf-8",
    )
    rebuild_lineage_index(settings)
    return LineageResult(landing_run_id=run_id, lineage_dir=output)


def rebuild_lineage_index(settings: Settings) -> LineageIndexResult:
    """Rebuild the run index from lineage records. Spark is not started.

    The index is a projection. Each ``lineage.json`` stays authoritative.
    Validation finishes before the existing index is replaced. The temporary
    file has a unique name in the lineage directory. One writer is the
    supported model: a later rebuild matches the directory again. A unique
    temporary name does not stop a later writer from publishing a stale read.
    """
    root = resolve_lineage_dir(settings.lineage_dir)
    runs = _index_runs(root)
    text = json.dumps({"runs": runs}, indent=2, sort_keys=True) + "\n"
    root.mkdir(parents=True, exist_ok=True)
    index_path = root / _INDEX_NAME
    _replace_atomic(index_path, text)
    return LineageIndexResult(lineage_dir=root, index_path=index_path, run_count=len(runs))


def _index_runs(root: Path) -> list[dict[str, Any]]:
    if not root.is_dir():
        return []
    runs: list[dict[str, Any]] = []
    for child in root.iterdir():
        if not child.is_dir() or _RUN_DIRECTORY.fullmatch(child.name) is None:
            continue
        record_path = child / _RECORD_NAME
        if not record_path.is_file():
            continue
        runs.append(_project_record(record_path, child.name))
    runs.sort(key=lambda item: str(item["run_id"]))
    return runs


def _project_record(path: Path, directory_name: str) -> dict[str, Any]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        raise ValueError(_MALFORMED) from exc
    if not isinstance(payload, dict):
        raise ValueError(_MALFORMED)
    fields = set(payload)
    if not _RECORD_REQUIRED <= fields or not fields <= _RECORD_FIELDS:
        raise ValueError(_MALFORMED)
    if "edges" in payload and not isinstance(payload["edges"], list):
        raise ValueError(_MALFORMED)
    match = _RUN_DIRECTORY.fullmatch(directory_name)
    run_id = payload["run_id"]
    freshness = payload["freshness"]
    if (
        match is None
        or not isinstance(run_id, str)
        or run_id != match.group(1)
        or not isinstance(freshness, str)
        or freshness == ""
    ):
        raise ValueError(_MALFORMED)
    stages = _project_stages(payload["stages"])
    return {
        "run_id": run_id,
        "freshness": freshness,
        "stages": stages,
        "observations": _project_observations(payload["observations"], stages),
        "stream": _project_stream(payload["stream"]),
    }


def _project_stages(value: Any) -> list[dict[str, Any]]:
    if not isinstance(value, list):
        raise ValueError(_MALFORMED)
    expected = stage_datasets()
    by_name: dict[str, dict[str, Any]] = {}
    for item in value:
        projected = _project_stage(item, expected)
        name = str(projected["name"])
        if name in by_name:
            raise ValueError(_MALFORMED)
        by_name[name] = projected
    if set(by_name) != set(expected):
        raise ValueError(_MALFORMED)
    return [by_name[name] for name in expected]


def _project_stage(
    stage: Any,
    expected: dict[str, tuple[str, ...]],
) -> dict[str, Any]:
    if not isinstance(stage, dict):
        raise ValueError(_MALFORMED)
    name = stage.get("name")
    status = stage.get("status")
    if not isinstance(name, str) or name not in expected or status not in _STAGE_STATUSES:
        raise ValueError(_MALFORMED)
    if status == "absent":
        if set(stage) != {"name", "status"}:
            raise ValueError(_MALFORMED)
        return {"name": name, "status": "absent"}
    fields = set(stage)
    if not _PRESENT_REQUIRED <= fields or not fields <= _PRESENT_FIELDS:
        raise ValueError(_MALFORMED)
    started_at = stage["started_at"]
    finished_at = stage["finished_at"]
    if not isinstance(started_at, str) or not isinstance(finished_at, str):
        raise ValueError(_MALFORMED)
    record: dict[str, Any] = {
        "name": name,
        "status": "present",
        "started_at": started_at,
        "finished_at": finished_at,
        "duration_seconds": _require_int(stage["duration_seconds"]),
        "datasets": _project_datasets(expected[name], stage["datasets"]),
    }
    if "rows_per_second" in stage:
        record["rows_per_second"] = _require_int(stage["rows_per_second"])
    return record


def _project_datasets(expected: tuple[str, ...], value: Any) -> dict[str, int]:
    if not isinstance(value, dict) or set(value) != set(expected):
        raise ValueError(_MALFORMED)
    return {name: _require_int(value[name]) for name in expected}


def _project_observations(value: Any, stages: list[dict[str, Any]]) -> dict[str, Any]:
    if not isinstance(value, dict) or not set(value) <= _OBSERVATION_FIELDS:
        raise ValueError(_MALFORMED)
    by_name = {str(stage["name"]): stage for stage in stages}
    projected: dict[str, Any] = {}
    if by_name["contract"]["status"] == "present":
        if "contract_violations" not in value:
            raise ValueError(_MALFORMED)
        projected["contract_violations"] = _require_int(value["contract_violations"])
    elif "contract_violations" in value:
        raise ValueError(_MALFORMED)
    if by_name["quality"]["status"] == "present":
        if any(key not in value for key in _QUALITY_OBSERVATIONS):
            raise ValueError(_MALFORMED)
        projected["telemetry_passed"] = _require_int(value["telemetry_passed"])
        projected["telemetry_violation"] = _require_int(value["telemetry_violation"])
        projected["rules"] = _project_rules(value["rules"])
        datasets = by_name["quality"]["datasets"]
        if not isinstance(datasets, dict):
            raise ValueError(_MALFORMED)
        if projected["telemetry_passed"] != datasets["telemetry_passed"]:
            raise ValueError(_MALFORMED)
        if projected["telemetry_violation"] != datasets["telemetry_violation"]:
            raise ValueError(_MALFORMED)
    elif any(key in value for key in _QUALITY_OBSERVATIONS):
        raise ValueError(_MALFORMED)
    return projected


def _project_rules(value: Any) -> dict[str, int]:
    if not isinstance(value, dict) or not value:
        raise ValueError(_MALFORMED)
    parsed: dict[str, int] = {}
    for name, count in value.items():
        if not isinstance(name, str) or name == "":
            raise ValueError(_MALFORMED)
        parsed[name] = _require_int(count)
    return parsed


def _project_stream(value: Any) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ValueError(_MALFORMED)
    status = value.get("status")
    if status == "absent":
        if set(value) != {"status"}:
            raise ValueError(_MALFORMED)
        return {"status": "absent"}
    if status != "present" or set(value) != _STREAM_PRESENT:
        raise ValueError(_MALFORMED)
    job = value["job"]
    source = value["input"]
    output = value["output"]
    if not isinstance(job, str) or not isinstance(source, str) or not isinstance(output, str):
        raise ValueError(_MALFORMED)
    return {
        "status": "present",
        "job": job,
        "input": source,
        "output": output,
        "rows": _require_int(value["rows"]),
    }


def _require_int(value: Any) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(_MALFORMED)
    return value


def _replace_atomic(path: Path, text: str) -> None:
    handle = tempfile.NamedTemporaryFile(
        mode="w",
        encoding="utf-8",
        newline="\n",
        dir=path.parent,
        prefix=f".{path.name}.",
        suffix=".tmp",
        delete=False,
    )
    temporary = Path(handle.name)
    try:
        with handle:
            handle.write(text)
        os.replace(temporary, path)
    finally:
        if temporary.exists():
            temporary.unlink()


def _require_graph(payload: dict[str, Any]) -> None:
    if payload.get("freshness") != _FRESHNESS:
        raise ValueError(_MISMATCH)
    stages = payload.get("stages")
    expected_stages = stage_datasets()
    if not isinstance(stages, dict) or set(stages) != set(expected_stages):
        raise ValueError(_MISMATCH)
    for name, datasets in expected_stages.items():
        if stages.get(name) != list(datasets):
            raise ValueError(_MISMATCH)
    if payload.get("edges") != expected_edges():
        raise ValueError(_MISMATCH)
    products = {name: list(inputs) for name, inputs in _PRODUCT_INPUTS}
    if payload.get("products") != products:
        raise ValueError(_MISMATCH)
    stream = {
        "job": _STREAM_JOB,
        "input": _STREAM_INPUT,
        "output": _STREAM_OUTPUT,
    }
    if payload.get("stream") != stream:
        raise ValueError(_MISMATCH)
    for edge in expected_edges():
        source = edge["input"]
        output = edge["output"]
        leaves_gold = source.startswith("gold.")
        uses_stream = source == _STREAM_INPUT or output == _STREAM_OUTPUT
        if leaves_gold or uses_stream:
            raise ValueError(_MISMATCH)


def _manifest_for(
    stage: str,
    settings: Settings,
    landing_dir: Path,
    run_id: str,
    landing_manifest: dict[str, Any],
) -> dict[str, Any] | None:
    if stage == "landing":
        return landing_manifest
    roots = {
        "contract": settings.contracts_dir,
        "bronze": settings.bronze_dir,
        "silver": settings.silver_dir,
        "gold": settings.gold_dir,
        "quality": settings.quality_dir,
        "product": settings.products_dir,
    }
    path = roots[stage] / landing_dir.name / "manifest.json"
    if not path.is_file():
        return None
    manifest = read_manifest(path)
    if manifest.get("landing_run_id") != run_id:
        raise ValueError(f"{stage} manifest run id does not match the landing run")
    return manifest


def _stage(
    name: str,
    datasets: tuple[str, ...],
    manifest: dict[str, Any] | None,
) -> dict[str, Any]:
    if manifest is None:
        return {"name": name, "status": "absent"}
    counts = _counts(name, manifest, datasets)
    started = _timestamp(manifest, name, "started_at")
    finished = _timestamp(manifest, name, "finished_at")
    elapsed = duration_seconds(started, finished)
    record: dict[str, Any] = {
        "name": name,
        "status": "present",
        "started_at": manifest["started_at"],
        "finished_at": manifest["finished_at"],
        "duration_seconds": elapsed,
        "datasets": counts,
    }
    telemetry = _TELEMETRY_COUNT.get(name)
    if telemetry is not None and elapsed >= 1:
        record["rows_per_second"] = counts[telemetry] // elapsed
    return record


def _observations(manifests: dict[str, dict[str, Any] | None]) -> dict[str, Any]:
    observations: dict[str, Any] = {}
    contract = manifests["contract"]
    if contract is not None:
        observations["contract_violations"] = _violation_total(contract)
    quality = manifests["quality"]
    if quality is not None:
        counts = _counts("quality", quality, _QUALITY_DATASETS)
        observations["telemetry_passed"] = counts["telemetry_passed"]
        observations["telemetry_violation"] = counts["telemetry_violation"]
        observations["rules"] = _rules(quality)
    return observations


def _stream(stream_dir: Path, graph: dict[str, Any]) -> dict[str, Any]:
    path = stream_dir / "manifest.json"
    if not path.is_file():
        return {"status": "absent"}
    manifest = read_manifest(path)
    expected = graph["stream"]
    if not isinstance(expected, dict) or manifest.get("topic") != expected.get("input"):
        raise ValueError("stream manifest topic does not match the lineage catalog")
    rows = manifest.get("rows")
    if not isinstance(rows, int):
        raise ValueError("stream manifest is missing a row count")
    return {
        "status": "present",
        "job": expected["job"],
        "input": expected["input"],
        "output": expected["output"],
        "rows": rows,
    }


def _landing_run_id(manifest: dict[str, Any], landing_dir: Path) -> str:
    run_id = manifest.get("run_id")
    if not isinstance(run_id, str) or landing_dir.name != f"run_id={run_id}":
        raise ValueError("landing manifest run id does not match the landing run")
    return run_id


def _counts(
    stage: str,
    manifest: dict[str, Any],
    datasets: tuple[str, ...],
) -> dict[str, int]:
    if stage == "product":
        return _product_counts(manifest, datasets)
    source = manifest.get("datasets")
    if not isinstance(source, dict):
        raise ValueError(f"{stage} manifest is missing dataset counts")
    counts: dict[str, int] = {}
    for name in datasets:
        entry = source.get(name)
        if not isinstance(entry, dict) or not isinstance(entry.get("rows"), int):
            raise ValueError(f"{stage} manifest is missing a row count for {name}")
        counts[name] = entry["rows"]
    return counts


def _product_counts(manifest: dict[str, Any], datasets: tuple[str, ...]) -> dict[str, int]:
    products = manifest.get("products")
    if not isinstance(products, dict):
        raise ValueError("product manifest is missing dataset counts")
    counts: dict[str, int] = {}
    for name in datasets:
        entry = products.get(name)
        if not isinstance(entry, dict) or not isinstance(entry.get("rows"), int):
            raise ValueError(f"product manifest is missing a row count for {name}")
        counts[name] = entry["rows"]
    return counts


def _violation_total(manifest: dict[str, Any]) -> int:
    datasets = manifest.get("datasets")
    if not isinstance(datasets, dict):
        raise ValueError("contract manifest is missing dataset counts")
    total = 0
    for name in DATASETS:
        entry = datasets.get(name)
        if not isinstance(entry, dict) or not isinstance(entry.get("violations"), int):
            raise ValueError(f"contract manifest is missing a violation count for {name}")
        total += entry["violations"]
    return total


def _rules(manifest: dict[str, Any]) -> dict[str, int]:
    rules = manifest.get("rules")
    if not isinstance(rules, dict) or not rules:
        raise ValueError("quality manifest is missing rules")
    parsed: dict[str, int] = {}
    for name, count in rules.items():
        if not isinstance(name, str) or not isinstance(count, int):
            raise ValueError("quality manifest is missing rules")
        parsed[name] = count
    return parsed


def _timestamp(manifest: dict[str, Any], stage: str, field: str) -> datetime:
    value = manifest.get(field)
    if not isinstance(value, str):
        raise ValueError(f"{stage} manifest is missing {field}")
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        raise ValueError(f"{stage} manifest is missing {field}")
    return parsed
