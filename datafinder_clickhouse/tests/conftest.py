"""ClickHouse for the specs: chDB, which runs in the process as DuckDB does (one session, with its tables in a folder that is removed after), and a ClickHouse
server, which is a container started with testcontainers (``clickhouse/clickhouse-server``, at the version of ``_IMAGE``), or the server that ``DATAFINDER_CLICKHOUSE_URL`` names
(``clickhouse://user:password@host:8123/database``), for one that is already running. Without either, the server tests are skipped."""
import os
import time

import pytest

_IMAGE = "clickhouse/clickhouse-server:26.12.2.9"  # a fixed version, so that a new release cannot change what the specs show: change it on purpose
_USER, _PASSWORD, _DATABASE = "specs", "testPassword", "specs"


@pytest.fixture(scope="session")
def clickhouse(tmp_path_factory):
    pytest.importorskip("chdb")
    from chdb import session
    started = session.Session(str(tmp_path_factory.mktemp("clickhouse")))
    yield started
    started.cleanup()


@pytest.fixture(scope="session")
def clickhouse_url():
    url = os.environ.get("DATAFINDER_CLICKHOUSE_URL")
    if url:
        yield url
        return
    pytest.importorskip("clickhouse_connect")
    containers = pytest.importorskip("testcontainers.core.container")
    from testcontainers.core.wait_strategies import HttpWaitStrategy
    container = (containers.DockerContainer(_IMAGE).with_env("CLICKHOUSE_USER", _USER).with_env("CLICKHOUSE_PASSWORD", _PASSWORD)
                 .with_env("CLICKHOUSE_DB", _DATABASE).with_env("CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT", "1")
                 .with_exposed_ports(8123)
                 .waiting_for(HttpWaitStrategy(8123, "/ping").for_status_code(200).with_startup_timeout(120)))
    try:
        container.start()  # waits for the message
    except Exception as error:  # no Docker, or no way to pull the image, or no server
        container.stop()
        pytest.skip(f"ClickHouse needs a container, and Docker could not start one: {error}")
    try:
        url = f"clickhouse://{_USER}:{_PASSWORD}@{container.get_container_host_ip()}:{container.get_exposed_port(8123)}/{_DATABASE}"
        _wait_for_a_connection(url)
        yield url
    finally:
        container.stop()


def _wait_for_a_connection(url: str, seconds: float = 60) -> None:
    """The log says the server is ready before the published port always reaches it, so try until a query works."""
    from datafinder_clickhouse.clickhouse_engine import ClickHouseEngine
    deadline = time.monotonic() + seconds
    while True:
        engine = ClickHouseEngine.from_url(url)
        try:
            engine.query_arrow("SELECT 1")
            return
        except Exception:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.5)
        finally:
            engine.close()


@pytest.fixture(scope="session")
def clickhouse_server(clickhouse_url):
    """The engine of the server, which connects when the first query runs."""
    from datafinder_clickhouse.clickhouse_engine import ClickHouseEngine
    engine = ClickHouseEngine.from_url(clickhouse_url)
    yield engine
    engine.close()
