import os
from pathlib import Path

import pytest

import lakeforge.lakehouse.session as session


def test_ivy_settings_try_the_google_mirror_before_maven_central() -> None:
    text = session._ivy_settings_path().read_text(encoding="utf-8")
    google = text.index("maven-central.storage-download.googleapis.com")
    central = text.index("repo1.maven.org")
    assert google < central


def test_prepare_process_prefers_ipv4(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("JAVA_HOME", "C:/java")
    monkeypatch.delenv("JAVA_TOOL_OPTIONS", raising=False)
    session._prepare_process(tmp_path)
    assert "-Djava.net.preferIPv4Stack=true" in os.environ["JAVA_TOOL_OPTIONS"]


def test_prepare_process_appends_ipv4_once(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("JAVA_HOME", "C:/java")
    monkeypatch.setenv("JAVA_TOOL_OPTIONS", "-Dfile.encoding=UTF-8")
    session._prepare_process(tmp_path)
    options = os.environ["JAVA_TOOL_OPTIONS"]
    assert options.startswith("-Dfile.encoding=UTF-8")
    assert options.count("-Djava.net.preferIPv4Stack=true") == 1
