import json
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
_RUNTIME = _ROOT / "platform" / "runtime.json"
_COMPOSE = _ROOT / "docker-compose.yml"
_SESSION = _ROOT / "src" / "lakeforge" / "lakehouse" / "session.py"
_INFRA = _ROOT / "infra"


def test_runtime_matches_compose_and_the_local_spark_session() -> None:
    document = json.loads(_RUNTIME.read_text(encoding="utf-8"))

    assert document["orchestrator"] == "docker-compose"
    assert document["services"] == _compose_services(_COMPOSE.read_text(encoding="utf-8"))
    assert document["spark"] == "local[1]"
    assert '.master("local[1]")' in _SESSION.read_text(encoding="utf-8")
    assert document["kubernetes"] is False


def test_infra_has_no_cluster_manifests() -> None:
    for path in _INFRA.rglob("*"):
        if not path.is_file() or ".terraform" in path.parts:
            continue
        if path.name in {"Chart.yaml", "Chart.yml"}:
            raise AssertionError(f"Helm chart in {path}")
        text = path.read_text(encoding="utf-8")
        assert "azurerm_kubernetes" not in text
        if path.suffix in {".yaml", ".yml"} and "apiVersion:" in text and "kind:" in text:
            raise AssertionError(f"Kubernetes manifest in {path}")


def _compose_services(text: str) -> list[str]:
    services: list[str] = []
    in_services = False
    for line in text.splitlines():
        if line == "services:":
            in_services = True
            continue
        if in_services and line and not line.startswith(" "):
            break
        service = line.startswith("  ") and not line.startswith("   ") and line.endswith(":")
        if in_services and service:
            services.append(line.strip().removesuffix(":"))
    return services
