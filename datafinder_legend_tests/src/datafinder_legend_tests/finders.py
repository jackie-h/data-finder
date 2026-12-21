"""Generate finders from a mapping markdown file, for SQL-only specs (no database is created or seeded)."""
from __future__ import annotations

import importlib
import inspect
import shutil
import sys
import tempfile
from contextlib import contextmanager
from pathlib import Path

from datafinder import MappingRuntime, Session
from datafinder_duckdb.duckdb_engine import DuckDbEngine

from datafinder_generator.generator import generate
from mapping_markdown.markdown_mapping import load


# The DuckDB database that the data being run on is in (set by ``seeded_database`` and ``seeded_suite``, for as long as it is): the finders of a mapping run
# their queries on it, in a session of one runtime. With none, the specs only write SQL, and no session is made.
DATABASE: list[Path] = []


@contextmanager
def generated_finders(mapping_file: Path):
    """Generate the finders for ``mapping_file`` and put them on ``sys.path``; imports are undone on exit. When a database is seeded (``DATABASE``), a session
    whose one runtime serves the mapping on it is open for as long."""
    tmp = tempfile.mkdtemp()
    before = set(sys.modules)
    sys.path.insert(0, tmp)
    session = None
    try:
        mapping = load(str(mapping_file))
        generate(mapping, tmp)
        if DATABASE:
            session = Session(MappingRuntime("duckdb", mapping.name, DuckDbEngine(str(DATABASE[-1]))))
        yield Path(tmp)
    finally:
        if session is not None:
            session.close()
        if tmp in sys.path:
            sys.path.remove(tmp)
        for name in set(sys.modules) - before:
            del sys.modules[name]
        shutil.rmtree(tmp, ignore_errors=True)


def finders_in(folder: Path) -> dict[str, object]:
    """The finder of each class the generator wrote in ``folder``, by the name of its class (``FirmFinder``)."""
    found: dict[str, object] = {}
    for file in sorted(folder.glob("*_finder.py")):
        module = importlib.import_module(file.stem)
        for name, value in vars(module).items():
            if inspect.isclass(value) and value.__module__ == module.__name__ and name.lower() == file.stem.replace("_", ""):  # not its related finders
                found[name] = value()
    return found
