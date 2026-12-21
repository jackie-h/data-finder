"""Tests of pool.py: when a pool connects, how many it holds, what it does with a connection that is returned, and when it closes the idle ones."""
import threading
import time

import pytest

from datafinder.pool import ConnectionPool, PoolClosedError


class Connection:
    def __init__(self):
        self.closed = False
        self.rollbacks = 0

    def rollback(self):
        self.rollbacks += 1

    def close(self):
        self.closed = True


def _pool(**options):
    made: list[Connection] = []

    def connect():
        made.append(Connection())
        return made[-1]
    return ConnectionPool(connect, **options), made


def _wait_for(condition, seconds=3.0):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.01)
    return condition()


def test_a_pool_connects_to_nothing_until_a_query_needs_a_connection():
    pool, made = _pool()
    assert made == [] and pool.size == 0
    with pool.connection():
        assert len(made) == 1 and pool.size == 1
    pool.close()


def test_a_connection_that_is_returned_is_used_again_and_rolled_back_so_it_holds_no_transaction():
    pool, made = _pool()
    with pool.connection() as first:
        pass
    assert first.rollbacks == 1 and pool.idle == 1
    with pool.connection() as second:
        pass
    assert second is first and len(made) == 1
    pool.close()


def test_a_pool_opens_no_more_than_its_size_and_a_query_waits_for_one_to_be_returned():
    pool, made = _pool(max_size=1)
    got = []
    with pool.connection() as only:
        worker = threading.Thread(target=lambda: got.append(pool.connection().__enter__()))
        worker.start()
        time.sleep(0.1)
        assert got == [] and len(made) == 1
    worker.join(3)
    assert got == [only] and len(made) == 1
    pool.close()


def test_a_query_that_waits_longer_than_the_wait_timeout_is_refused():
    pool, _ = _pool(max_size=1, wait_timeout=0.05)
    with pool.connection():
        with pytest.raises(TimeoutError, match="all 1 are in use"):
            with pool.connection():
                pass
    pool.close()


def test_a_connection_that_the_server_closed_while_it_was_idle_is_not_given_out():
    pool, made = _pool()
    with pool.connection() as first:
        pass
    first.closed = True
    with pool.connection() as second:
        assert second is not first
    assert len(made) == 2
    pool.close()


def test_a_connection_that_cannot_be_made_is_not_counted_and_the_error_is_raised():
    calls = []

    def connect():
        calls.append(1)
        raise ConnectionError("down")
    pool = ConnectionPool(connect, max_size=1)
    for _ in range(2):
        with pytest.raises(ConnectionError, match="down"):
            with pool.connection():
                pass
    assert len(calls) == 2 and pool.size == 0


def test_a_connection_whose_rollback_fails_is_closed_and_not_kept():
    pool, _ = _pool()
    with pool.connection() as connection:
        connection.rollback = lambda: (_ for _ in ()).throw(ConnectionError("gone"))
    assert connection.closed and pool.idle == 0 and pool.size == 0
    pool.close()


def test_a_connection_that_nobody_uses_is_closed_after_the_idle_timeout():
    pool, made = _pool(idle_timeout=0.05)
    with pool.connection():
        pass
    assert pool.idle == 1
    assert _wait_for(lambda: pool.idle == 0)
    assert made[0].closed and pool.size == 0
    pool.close()


def test_a_connection_that_is_used_again_in_time_is_not_closed():
    pool, made = _pool(idle_timeout=5)
    with pool.connection():
        pass
    with pool.connection():
        pass
    time.sleep(0.05)
    assert not made[0].closed and pool.idle == 1
    pool.close()


def test_closing_a_pool_closes_the_idle_connections_refuses_new_ones_and_closes_one_in_use_when_it_is_returned():
    pool, made = _pool(max_size=2)
    with pool.connection():
        with pool.connection():
            pass
        assert pool.idle == 1
        pool.close()
        assert made[0].closed or made[1].closed
    assert all(connection.closed for connection in made)
    assert pool.size == 0
    with pytest.raises(PoolClosedError):
        with pool.connection():
            pass
    pool.close()


def test_a_pool_holds_at_least_one_connection():
    with pytest.raises(ValueError, match="at least one"):
        ConnectionPool(lambda: None, max_size=0)
