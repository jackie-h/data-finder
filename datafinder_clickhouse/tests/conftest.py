"""A ClickHouse (chDB, which runs in the process as DuckDB does) for the specs: one session, with its tables in a folder that is removed after."""
import pytest

pytest.importorskip("chdb")


@pytest.fixture(scope="session")
def clickhouse(tmp_path_factory):
    from chdb import session
    started = session.Session(str(tmp_path_factory.mktemp("clickhouse")))
    yield started
    started.cleanup()
