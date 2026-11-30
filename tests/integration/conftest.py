"""One Spark session for the integration suite.

Production commands still create and stop their own session when the caller
does not pass one. Tests pass this session in, and the commands leave it
running. The warehouse and Spark configuration are fixed at startup because
``SparkSession.builder.getOrCreate`` returns the live session unchanged.
"""

from collections.abc import Iterator

import pytest
from pyspark.sql import SparkSession

from lakeforge.lakehouse.session import build_session


@pytest.fixture(scope="session")
def spark_session(tmp_path_factory: pytest.TempPathFactory) -> Iterator[SparkSession]:
    warehouse = tmp_path_factory.mktemp("spark-warehouse")
    session = build_session(warehouse_dir=warehouse)
    try:
        yield session
    finally:
        session.stop()


@pytest.fixture(autouse=True)
def _isolate_shared_spark(request: pytest.FixtureRequest) -> Iterator[None]:
    if "spark_session" not in request.fixturenames:
        yield
        return
    session: SparkSession = request.getfixturevalue("spark_session")
    _clear_spark_state(session)
    yield
    _clear_spark_state(session)
    if SparkSession.getActiveSession() is not session:
        raise RuntimeError("shared Spark session was stopped")


def _clear_spark_state(session: SparkSession) -> None:
    for query in list(session.streams.active):
        query.stop()
    session.catalog.clearCache()
    for table in session.catalog.listTables():
        if table.isTemporary:
            session.catalog.dropTempView(table.name)
