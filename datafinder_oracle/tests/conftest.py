"""An Oracle database for the specs: the container that Legend's Oracle tests use (``gvenzl/oracle-xe:21-slim-faststart``, database ``TESTDB``), started
with testcontainers, or the database that ``DATAFINDER_ORACLE_DSN`` (``host:port/service``) names, for one that is already running. Without either, the tests are skipped.
The image is for amd64, so on an ARM machine Docker runs it under emulation, which is slow to start."""
import contextlib
import os

import pytest

pytest.importorskip("oracledb")

_USER = "system"
_PASSWORD = "testPassword"
_IMAGE = "gvenzl/oracle-xe:21-slim-faststart"


@pytest.fixture(scope="session")
def oracle_dsn():
    dsn = os.environ.get("DATAFINDER_ORACLE_DSN")
    if dsn:
        yield dsn
        return
    testcontainers = pytest.importorskip("testcontainers.core.container")
    from testcontainers.core.wait_strategies import LogMessageWaitStrategy
    container = (testcontainers.DockerContainer(_IMAGE).with_env("ORACLE_PASSWORD", _PASSWORD).with_env("ORACLE_DATABASE", "TESTDB")
                 .with_exposed_ports(1521).with_kwargs(platform="linux/amd64")
                 .waiting_for(LogMessageWaitStrategy("DATABASE IS READY TO USE!").with_startup_timeout(600)))
    try:
        container.start()  # waits for the message
    except Exception as error:  # no Docker, or no way to pull the image, or the database was not ready in time
        # start() has made the container before it waits, and a container nobody stops outlives the run: the exit hook of testcontainers stops its
        # reaper (Ryuk) before the reaper acts
        with contextlib.suppress(Exception):
            container.stop()
        pytest.skip(f"Oracle needs a container, and Docker could not start one: {error}")
    try:
        yield f"{container.get_container_host_ip()}:{container.get_exposed_port(1521)}/TESTDB"
    finally:
        container.stop()


@pytest.fixture(scope="session")
def oracle(oracle_dsn):
    """The function that connects to the database as the user that owns the tables of the specs."""
    import oracledb
    return lambda: oracledb.connect(user=_USER, password=_PASSWORD, dsn=oracle_dsn)
