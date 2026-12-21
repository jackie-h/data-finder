"""A ``MappingRuntime`` is where the data of a mapping is, and a ``Session`` is the runtimes a program runs its queries on.

The finders are generated in advance and hold no connection. A query asks the current session for the runtime that serves its mapping, and the runtime for the
connection of the data store its tables are in::

    session = Session(MappingRuntime("qa", "Finance Mapping", "duckdb:///qa.db"))
    trade.find_all([...]).to_pandas()                     # the one runtime of the mapping runs it

    session = Session(MappingRuntime("qa", "Finance Mapping", qa_url), MappingRuntime("uat", "Finance Mapping", uat_url))
    with session.on("uat"):                                # two runtimes serve the mapping: say which
        trade.find_all([...]).to_pandas()

A runtime connects to nothing until a query runs, and holds what it connected until it is closed (``session.close()``, the end of ``with Session(...)``, or
the end of the program). A new session replaces the current one and closes it.
"""
from __future__ import annotations

import atexit
import contextvars
import importlib
import importlib.metadata
import threading
import weakref
from collections.abc import Callable, Iterator, Mapping as MappingOf
from contextlib import contextmanager
from typing import Any, TypeVar

from model.relational import stores_of

T = TypeVar("T")

BACKENDS_GROUP = "datafinder.backends"
_REGISTERED: dict[str, Callable[..., Any]] = {}


def register_backend(scheme: str, make: Callable[..., Any]) -> None:
    """Make ``make(url)`` the runner of the connections whose URL has the scheme. A package that has an engine says so in its entry points instead, and the
    engine is imported when a connection of its scheme is first used (``[project.entry-points."datafinder.backends"]``, ``scheme = "module:Class"``,
    where ``Class.from_url(url)`` makes the runner): the core does not know which backends there are."""
    _REGISTERED[scheme.lower()] = make


def backends() -> dict[str, Callable[..., Any]]:
    """The schemes that have a backend, each with what makes its runner from a URL: those registered, and those that installed packages declare."""
    found: dict[str, Callable[..., Any]] = {}
    for entry in importlib.metadata.entry_points(group=BACKENDS_GROUP):
        found[entry.name.lower()] = lambda url, entry=entry, **options: entry.load().from_url(url, **options)
    found.update(_REGISTERED)
    return found


NO_SESSION = "There is no session to run the query on: make one, as Session(MappingRuntime(name, mapping, connection))"


class NoRuntimeError(RuntimeError):
    """A query was run with no runtime to run it on."""


class AmbiguousRuntimeError(RuntimeError):
    """A query was run when several runtimes serve its mapping, and none was chosen."""


def runner_from(connection: Any, **options: Any) -> Any:
    """The runner of a connection: a URL (``duckdb:///file.db``) is made into one by the backend its scheme names, and an object that is a runner already
    (it has ``select``) is its own. ``options`` (``authentication=``, and what the backend takes, such as ``config_dir=``) go to the backend that makes a
    runner of a URL; a backend that does not take one refuses it, and a runner that is made already has had its own."""
    if isinstance(connection, str):
        scheme = connection.split(":", 1)[0].lower()
        known = backends()
        if scheme not in known:
            raise ValueError(f"No backend is known for the connection '{connection}' (schemes: {', '.join(sorted(known)) or 'none: install a package that has an engine'})")
        return known[scheme](connection, **options)
    if hasattr(connection, "select") and hasattr(connection, "sql"):
        return connection
    raise TypeError(f"A connection is a URL or a query runner, not {connection!r}")


def _stores_of_mapping(mapping: Any) -> list[str]:
    """The names of the data stores the tables of a ``model.mapping.Mapping`` are in."""
    found: list[str] = []
    for class_mapping in mapping.mappings:
        for property_mapping in class_mapping.property_mappings:
            table = getattr(getattr(property_mapping, "target", None), "table", None)
            for store in stores_of(table):
                if store not in found:
                    found.append(store)
    return found


class MappingRuntime:
    """The connections to the data stores of one mapping: what a query of the mapping runs on.

    ``mapping`` is the name of the mapping (the title of its markdown), or the Mapping itself, whose data stores then say what ``connections`` must have.
    ``connections`` is a dict from the name of each data store to its connection, a URL or a runner (``duckdb:///file.db``); a mapping that has one data
    store may be given its connection alone. ``authentication`` (``"kerberos"``, ``KerberosAuthentication()`` or ``BasicAuthentication(user, password)``) and
    the options of a backend (``config_dir=`` for Oracle) are given to each connection that is a URL. Nothing is connected until a query runs.
    """

    def __init__(self, name: str, mapping: Any, connections: Any, **options: Any):
        self.name = name
        self._options = options  # how each URL is connected to: ``authentication=`` and what the backend takes (``config_dir=``)
        self.mapping = mapping if isinstance(mapping, str) else mapping.name
        self._runners: dict[str | None, Any] = {}
        self._closed = False
        self._lock = threading.Lock()
        if isinstance(connections, MappingOf):
            self._connections: dict[str | None, Any] = dict(connections)
            if not self._connections:
                raise ValueError(f"The runtime '{name}' has no connection")
        else:
            self._connections = {None: connections}  # the only data store's, whatever it is called
        if not isinstance(mapping, str):
            stores = _stores_of_mapping(mapping)
            if None in self._connections:
                if len(stores) > 1:
                    raise ValueError(f"The mapping '{self.mapping}' has the data stores {', '.join(stores)}: the runtime '{name}' needs a connection for each")
            else:
                missing = [store for store in stores if store not in self._connections]
                unknown = [store for store in self._connections if store not in stores]
                if missing or unknown:
                    raise ValueError(f"The runtime '{name}' has connections for {sorted(map(str, self._connections))}, but the mapping '{self.mapping}' "
                                     f"has the data stores {stores}")
        weakref.finalize(self, MappingRuntime._close_runners, self._runners)

    def runner_for(self, store: str | None) -> Any:
        """The runner of the connection of ``store`` (the only connection, if it was given alone), made when it is first asked for."""
        if self._closed:
            raise NoRuntimeError(f"The runtime '{self.name}' is closed")
        key = store if store in self._connections else None
        if key not in self._connections:
            raise NoRuntimeError(f"The runtime '{self.name}' has no connection for the data store '{store}' "
                                 f"(it has {', '.join(sorted(map(str, self._connections)))})")
        with self._lock:
            if key not in self._runners:
                self._runners[key] = runner_from(self._connections[key], **self._options)
            return self._runners[key]

    def only_runner(self) -> Any:
        """The runner of the one connection this runtime has."""
        if len(self._connections) != 1:
            raise AmbiguousRuntimeError(f"The runtime '{self.name}' has a connection for each of {', '.join(sorted(map(str, self._connections)))}: a query says which")
        return self.runner_for(next(iter(self._connections)))

    @staticmethod
    def _close_runners(runners: dict) -> None:
        for runner in list(runners.values()):
            close = getattr(runner, "close", None)
            if close is not None:
                close()
        runners.clear()

    def close(self) -> None:
        """Close what this runtime connected. It can be called again."""
        self._closed = True
        MappingRuntime._close_runners(self._runners)

    @property
    def closed(self) -> bool:
        return self._closed

    def catalog_reader(self, store: str | None = None) -> Any:
        """A catalog reader on the connection of ``store`` (the only one, if it was given alone), where its backend has one."""
        runner = self.runner_for(store)
        reader = getattr(runner, "catalog_reader", None)
        if reader is None:
            raise NotImplementedError(f"The backend of the runtime '{self.name}' has no catalog reader")
        return reader()


_current: "Session | None" = None
_current_lock = threading.Lock()
_selected: contextvars.ContextVar[tuple[str, ...]] = contextvars.ContextVar("datafinder_selected_runtimes", default=())


def current_session() -> "Session | None":
    """The session queries run on, or none."""
    return _current


def only_runner() -> Any:
    """The runner of the current session's one runtime and connection, for what is run with no query to say which (a view). It is an error to have no session."""
    session = _current
    if session is None:
        raise NoRuntimeError(NO_SESSION)
    return session.only_runner()


class Session:
    """The runtimes of a program. A new session becomes the current one, and closes the one it replaces (``make_current=False`` leaves the current one
    alone, for a test that needs two). It closes its runtimes with ``close``, at the end of ``with Session(...)``, and when the program ends."""

    def __init__(self, *runtimes: MappingRuntime, make_current: bool = True):
        names = [runtime.name for runtime in runtimes]
        duplicates = sorted({name for name in names if names.count(name) > 1})
        if duplicates:
            raise ValueError(f"A session cannot have two runtimes of the same name: {', '.join(duplicates)}")
        self.runtimes: dict[str, MappingRuntime] = {runtime.name: runtime for runtime in runtimes}
        self._closed = False
        if make_current:
            global _current
            with _current_lock:
                previous, _current = _current, self
            if previous is not None and previous is not self:
                previous.close()
            atexit.register(_close_at_exit, weakref.ref(self))

    # --- the lifetime ---
    def close(self) -> None:
        """Close every runtime. A closed session is not the current one any more. It can be called again."""
        global _current
        self._closed = True
        with _current_lock:
            if _current is self:
                _current = None
        for runtime in self.runtimes.values():
            runtime.close()

    @property
    def closed(self) -> bool:
        return self._closed

    def __enter__(self) -> "Session":
        return self

    def __exit__(self, *exception) -> None:
        self.close()

    # --- choosing a runtime ---
    @contextmanager
    def on(self, *names: str) -> Iterator["Session"]:
        """Within the block, a query that two or more runtimes serve runs on the one of these names that serves its mapping."""
        unknown = [name for name in names if name not in self.runtimes]
        if unknown:
            raise KeyError(f"No runtime of the name {', '.join(unknown)} (the session has {', '.join(self.runtimes)})")
        # a name chosen here replaces an outer choice among the runtimes of the same mapping (the others stay chosen)
        replaced = {self.runtimes[name].mapping for name in names}
        kept = tuple(outer for outer in _selected.get() if outer not in self.runtimes or self.runtimes[outer].mapping not in replaced)
        token = _selected.set((*kept, *names))
        try:
            yield self
        finally:
            _selected.reset(token)

    def runtime_for(self, mapping: str | None) -> MappingRuntime:
        """The runtime of ``mapping`` to run a query on: the one the enclosing ``on`` block names, or else the only one that serves it."""
        if self._closed:
            raise NoRuntimeError("This session is closed")
        serving = [runtime for runtime in self.runtimes.values() if mapping is None or runtime.mapping == mapping]
        if not serving:
            raise NoRuntimeError(f"No runtime in this session serves the mapping '{mapping}'")
        chosen = [runtime for runtime in serving if runtime.name in _selected.get()]
        if len(chosen) == 1:
            return chosen[0]
        if len(serving) == 1:
            return serving[0]
        names = ", ".join(runtime.name for runtime in serving)
        if chosen:
            raise AmbiguousRuntimeError(f"The mapping '{mapping}' is served by {names}, and more than one of them is chosen")
        raise AmbiguousRuntimeError(f"The mapping '{mapping}' has the runtimes {names}: choose one with `with session.on(name):`")

    def runner_for(self, mapping: str | None, stores: list[str]) -> Any:
        """The runner a query of ``mapping`` that reads ``stores`` runs on: the connection of its data store, in the runtime that is chosen."""
        runtime = self.runtime_for(mapping)
        return runtime.runner_for(stores[0] if stores else None)

    def only_runner(self) -> Any:
        """The runner of the one runtime and connection of this session, for what is run with no query to say which (a view)."""
        if self._closed:
            raise NoRuntimeError("This session is closed")
        chosen = [runtime for runtime in self.runtimes.values() if runtime.name in _selected.get()]
        runtimes = chosen if len(chosen) == 1 else list(self.runtimes.values())
        if len(runtimes) != 1:
            raise AmbiguousRuntimeError(f"The runtimes {', '.join(self.runtimes)} are all candidates: choose one with `with session.on(name):`")
        return runtimes[0].only_runner()

    # --- running one query on each runtime ---
    def each(self, build: Callable[[], Any], mapping: str | None = None) -> dict[str, Any]:
        """The result of ``build()`` on each runtime that serves ``mapping`` (every runtime, if none is named), by the runtime's name. ``build`` makes the
        query and takes its rows out (``lambda: trade.find_all([...]).to_pandas()``), and is called once for each runtime, inside ``on(name)``."""
        found: dict[str, Any] = {}
        for name, runtime in self.runtimes.items():
            if mapping is None or runtime.mapping == mapping:
                with self.on(name):
                    found[name] = build()
        return found


def _close_at_exit(session: "weakref.ReferenceType[Session]") -> None:
    held = session()
    if held is not None:
        held.close()
