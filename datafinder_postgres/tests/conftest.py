"""A PostgreSQL database with pgvector for the specs: a container started with testcontainers (``pgvector/pgvector:pg16``), or the database that
``DATAFINDER_POSTGRES_DSN`` (a libpq connection string) names, for one that is already running. Without either, the tests are skipped."""
import contextlib
import os
import time

import pytest

pytest.importorskip("psycopg")

_IMAGE = "pgvector/pgvector:pg16"


@pytest.fixture(scope="session")
def postgres_dsn():
    dsn = os.environ.get("DATAFINDER_POSTGRES_DSN")
    if dsn:
        yield dsn
        return
    containers = pytest.importorskip("testcontainers.core.container")
    from testcontainers.core.wait_strategies import LogMessageWaitStrategy
    container = (containers.DockerContainer(_IMAGE).with_env("POSTGRES_PASSWORD", "testPassword").with_env("POSTGRES_DB", "specs")
                 .with_exposed_ports(5432)
                 .waiting_for(LogMessageWaitStrategy("database system is ready to accept connections", times=2).with_startup_timeout(120)))
    try:
        container.start()  # waits for the message
    except Exception as error:  # no Docker, or no way to pull the image, or the database was not ready in time
        # start() has made the container before it waits, and a container nobody stops outlives the run: the exit hook of testcontainers stops its
        # reaper (Ryuk) before the reaper acts
        with contextlib.suppress(Exception):
            container.stop()
        pytest.skip(f"Postgres needs a container, and Docker could not start one: {error}")
    try:
        dsn = f"host={container.get_container_host_ip()} port={container.get_exposed_port(5432)} dbname=specs user=postgres password=testPassword"
        _wait_for_a_connection(dsn)
        yield dsn
    finally:
        container.stop()


def _wait_for_a_connection(dsn: str, seconds: float = 60) -> None:
    """The log says the server is ready before the published port always reaches it, and the first connections can be dropped, so try until one works."""
    import psycopg
    deadline = time.monotonic() + seconds
    while True:
        try:
            psycopg.connect(dsn, connect_timeout=5).close()
            return
        except psycopg.OperationalError:
            if time.monotonic() > deadline:
                raise
            time.sleep(0.5)


@pytest.fixture(scope="session")
def postgres(postgres_dsn):
    """The function that connects to the database."""
    import psycopg
    return lambda: psycopg.connect(postgres_dsn)
