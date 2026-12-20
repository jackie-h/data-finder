"""A pool of the connections to one database server, for the engines of a server (PostgreSQL, Oracle).

It opens no connection until a query needs one, opens at most ``max_size``, keeps the connections a query has finished with, and closes any that nobody has
used for ``idle_timeout`` seconds, so that a notebook that has gone quiet holds none. It works for any DB-API connection (``connect()`` gives one; it may have
``rollback()``, ``close()`` and a ``closed`` flag, which are used when it has them)::

    pool = ConnectionPool(lambda: psycopg.connect(dsn), max_size=4, idle_timeout=60)
    with pool.connection() as connection:
        ...
    pool.close()
"""
from __future__ import annotations

import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Any


class PoolClosedError(RuntimeError):
    """A connection was asked of a pool that is closed."""


class ConnectionPool:
    def __init__(self, connect: Callable[[], Any], max_size: int = 4, idle_timeout: float = 60.0, wait_timeout: float = 30.0):
        if max_size < 1:
            raise ValueError("A pool holds at least one connection")
        self._connect = connect
        self.max_size = max_size
        self.idle_timeout = idle_timeout
        self.wait_timeout = wait_timeout
        self._condition = threading.Condition()
        self._idle: list[tuple[Any, float]] = []  # (connection, when it was returned), the one returned last at the end
        self._open = 0  # connections that exist: idle, in use, or being made
        self._closed = False
        self._reaper: threading.Thread | None = None

    # --- what the pool holds ---
    @property
    def size(self) -> int:
        """The connections that are open, idle or in use."""
        with self._condition:
            return self._open

    @property
    def idle(self) -> int:
        """The connections that are open and not in use."""
        with self._condition:
            return len(self._idle)

    @property
    def closed(self) -> bool:
        return self._closed

    # --- using a connection ---
    @contextmanager
    def connection(self) -> Iterator[Any]:
        """A connection for the block, which goes back to the pool after it (rolled back, so that a transaction a query began is not held open)."""
        connection = self._acquire()
        try:
            yield connection
        finally:
            self._release(connection)

    def _acquire(self) -> Any:
        deadline = time.monotonic() + self.wait_timeout
        with self._condition:
            while True:
                if self._closed:
                    raise PoolClosedError("The pool is closed")
                while self._idle:
                    connection, _ = self._idle.pop()
                    if not getattr(connection, "closed", False):
                        return connection
                    self._open -= 1  # the server closed it while it was idle
                if self._open < self.max_size:
                    self._open += 1
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(f"No connection was free within {self.wait_timeout}s: all {self.max_size} are in use")
                self._condition.wait(remaining)
        try:
            return self._connect()  # not under the lock: connecting is slow
        except BaseException:
            with self._condition:
                self._open -= 1
                self._condition.notify()
            raise

    def _release(self, connection: Any) -> None:
        keep = not self._closed and not getattr(connection, "closed", False)
        if keep:
            try:
                rollback = getattr(connection, "rollback", None)
                if rollback is not None:
                    rollback()
            except Exception:
                keep = False
        if not keep:
            self._discard(connection)
            return
        with self._condition:
            if self._closed:
                keep = False
            else:
                self._idle.append((connection, time.monotonic()))
                self._condition.notify()
                self._start_reaper()
        if not keep:
            self._discard(connection)

    def _discard(self, connection: Any) -> None:
        with self._condition:
            self._open -= 1
            self._condition.notify()
        self._close(connection)

    @staticmethod
    def _close(connection: Any) -> None:
        try:
            connection.close()
        except Exception:
            pass

    # --- closing the idle ---
    def _start_reaper(self) -> None:
        """Called with the lock held: a thread that closes the connections that have been idle too long, which ends when there are none idle."""
        if self.idle_timeout is None or (self._reaper is not None and self._reaper.is_alive()):
            return
        self._reaper = threading.Thread(target=self._reap, name="datafinder-pool-reaper", daemon=True)
        self._reaper.start()

    def _reap(self) -> None:
        while True:
            expired: list[Any] = []
            wait: float | None = None
            with self._condition:
                if self._closed or not self._idle:
                    self._reaper = None
                    return
                now = time.monotonic()
                kept = []
                for connection, since in self._idle:
                    if now - since >= self.idle_timeout:
                        expired.append(connection)
                    else:
                        kept.append((connection, since))
                self._idle = kept
                self._open -= len(expired)
                if expired:
                    self._condition.notify_all()
                if kept:
                    wait = max(kept[0][1] + self.idle_timeout - now, 0.001)
                else:
                    self._reaper = None
            for connection in expired:
                self._close(connection)
            if wait is None:
                return
            with self._condition:
                self._condition.wait(wait)

    def close(self) -> None:
        """Close the idle connections and refuse new queries; one that is in use is closed when it is returned. It can be called again."""
        with self._condition:
            self._closed = True
            idle, self._idle = self._idle, []
            self._open -= len(idle)
            self._condition.notify_all()
        for connection, _ in idle:
            self._close(connection)
