import lakeforge


def test_package_version() -> None:
    assert lakeforge.__version__ == "0.12.0"
