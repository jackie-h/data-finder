"""The TPC-BiH data generator, which is a script of data-finder-specs (``specs/tpch_bih/generate_data.py``, see its docstring for what it follows):
this module imports it, so that the tests and tools use it as ``datafinder_examples_tests.tpch_bih_generator``."""
import sys

from datafinder_examples import specs_root

sys.path.insert(0, str(specs_root() / "specs" / "tpch_bih"))

from generate_data import (  # noqa: E402
    APPLICATION_TIME, COLUMNS, INF_D, INF_T, KEYS, SCENARIOS, SYS_END, SYS_START, Generator, add_months, generate,
)

__all__ = ["APPLICATION_TIME", "COLUMNS", "INF_D", "INF_T", "KEYS", "SCENARIOS", "SYS_END", "SYS_START", "Generator", "add_months", "generate"]
