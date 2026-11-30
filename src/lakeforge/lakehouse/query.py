"""Read one published product for a caller that does not import LakeForge."""

import json
import logging
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession

from lakeforge.config import Settings
from lakeforge.ingest.landing import read_manifest
from lakeforge.lakehouse.paths import resolve_delta_run, resolve_queries_dir
from lakeforge.lakehouse.product import PRODUCT_TABLES, load_descriptors
from lakeforge.lakehouse.session import build_session, default_warehouse_dir
from lakeforge.lakehouse.snapshot import landing_run_id

_LOGGER = logging.getLogger("lakeforge.query")
_MISMATCH = "query interface does not match the product catalog"


@dataclass(frozen=True, slots=True)
class QueryResult:
    """Outcome of one product read."""

    product: str
    run_id: str
    queries_dir: Path


def interface_path() -> Path:
    """Return the checked-in ForgeFlow interface."""
    return Path(__file__).resolve().parents[3] / "forgeflow" / "interface.json"


def run_query(
    settings: Settings,
    product: str,
    products_run: Path,
    *,
    spark: SparkSession | None = None,
) -> QueryResult:
    """Write one product snapshot as JSON. The command exits when the file is written."""
    queries_root = resolve_queries_dir(settings.queries_dir)
    interface = _load_interface()
    if product in interface["refused"]:
        raise ValueError(interface["refused"][product])
    if product not in interface["products"]:
        raise ValueError(f"unknown product {product}")
    table = _table_name(product)
    products_dir = resolve_delta_run(
        settings.products_dir,
        products_run,
        (table,),
        layer="products",
    )
    columns = _columns(product)
    manifest = read_manifest(products_dir / "manifest.json")
    run_id = landing_run_id(manifest, products_dir)
    session = spark if spark is not None else build_session(warehouse_dir=default_warehouse_dir())
    try:
        rows = _rows(session, products_dir / table, columns)
    finally:
        if spark is None:
            session.stop()
    output = queries_root / products_dir.name
    output.mkdir(parents=True, exist_ok=True)
    document = {
        "product": product,
        "run_id": run_id,
        "columns": list(columns),
        "rows": rows,
    }
    (output / f"{product}.json").write_text(
        json.dumps(document, indent=2) + "\n",
        encoding="utf-8",
    )
    _LOGGER.info(
        "query finished",
        extra={"run_id": run_id, "dataset": product, "row_count": len(rows)},
    )
    return QueryResult(product=product, run_id=run_id, queries_dir=output)


def _load_interface() -> dict[str, Any]:
    path = interface_path()
    if not path.is_file():
        raise ValueError(_MISMATCH)
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise ValueError(_MISMATCH)
    products = payload.get("products")
    expected = [name for name, _table, _domain, _columns, _rules in PRODUCT_TABLES]
    if products != expected:
        raise ValueError(_MISMATCH)
    load_descriptors()
    refused_rows = payload.get("refused")
    if not isinstance(refused_rows, list):
        raise ValueError(_MISMATCH)
    refused: dict[str, str] = {}
    for row in refused_rows:
        if not isinstance(row, dict):
            raise ValueError(_MISMATCH)
        name = row.get("name")
        reason = row.get("reason")
        if not isinstance(name, str) or not isinstance(reason, str) or not reason:
            raise ValueError(_MISMATCH)
        if name in expected or name in refused:
            raise ValueError(_MISMATCH)
        refused[name] = reason
    return {"products": products, "refused": refused}


def _columns(product: str) -> tuple[str, ...]:
    for name, _table, _domain, columns, _rules in PRODUCT_TABLES:
        if name == product:
            return columns
    raise ValueError(f"unknown product {product}")


def _table_name(product: str) -> str:
    for name, table, _domain, _columns, _rules in PRODUCT_TABLES:
        if name == product:
            return table
    raise ValueError(f"unknown product {product}")


def _rows(spark: SparkSession, table: Path, columns: tuple[str, ...]) -> list[dict[str, Any]]:
    frame = spark.read.format("delta").load(table.as_posix())
    missing = [name for name in columns if name not in frame.columns]
    if missing:
        raise ValueError(f"product run is missing {', '.join(missing)}")
    selected = frame.select(*columns).sort(columns[0])
    rows: list[dict[str, Any]] = []
    for record in selected.collect():
        raw = record.asDict()
        rows.append({column: _json_value(raw[column]) for column in columns})
    return rows


def _json_value(value: object) -> object:
    if isinstance(value, datetime):
        moment = value if value.tzinfo is not None else value.astimezone()
        return moment.astimezone(UTC).isoformat(timespec="seconds")
    if isinstance(value, date):
        return value.isoformat()
    return value
